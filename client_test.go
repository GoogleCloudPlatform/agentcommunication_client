// Copyright 2023 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/testing/protocmp"
	"github.com/mdlayher/vsock"

	statuspb "google.golang.org/genproto/googleapis/rpc/status"

	apb "google.golang.org/protobuf/types/known/anypb"
	acpb "github.com/GoogleCloudPlatform/agentcommunication_client/gapic/agentcommunicationpb"
)

const (
	testChannelID  = "test-channel"
	testResourceID = "projects/test-project/zones/test-region-zone/instances/test-instance"
	bufSize        = 1024 * 1024

	metadataMessageRateLimitValue = 100
	metadataBandwidthLimitValue   = 1000000000

	// This is a minimal token that our code can parse, it should be a valid JWT token but was
	// generated just for this test.
	rawToken = "eyJhbGciOiIiLCJ0eXAiOiIifQ.eyJpc3MiOiIiLCJhdWQiOiIiLCJleHAiOjEyNTc4OTc1OTAsImlhdCI6MTI1Nzg5Mzk5MH0.P1kofb3I0Eaxd6xAWI0mLrfR2k48sIU9K_iWpwXQIX66Cd95dXtkGJ8JQ74KIWHK_HSYB7i7kSbukDl6VjDc1HrZlRtM8pVNbIv0lHyDe8FZgvW2w33964hk96I0M2NcSLyj6jO42yvWEs0VFJwoAuWtX9jXUqb7vlQf-ElmUXbx5jsKvMqjS6KtT44wQzUg9MjsOTfU9AEKhn-p0liNb-QJxG2Z0NzGI6dCfKchd-mXgpnn0r_2OAZ0aCICNu50ye74hfPCkEpTK5w4PWDoLNhWhJabBSoM4umct49G3nZ5jO1Auh50QaprskS_c82ZzgttNvNzv3NShHAAODCI8w"
)

func TestMain(m *testing.M) {
	DebugLogging = true

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/instance/zone":
			fmt.Fprint(w, "test-region-zone")
		case "/computeMetadata/v1/project/numeric-project-id":
			fmt.Fprint(w, "test-project")
		case "/computeMetadata/v1/instance/id":
			fmt.Fprint(w, "test-instance")
		case "/computeMetadata/v1/instance/service-accounts/default/identity":
			fmt.Fprint(w, rawToken)
		}
	}))

	if err := os.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(ts.URL, "http://")); err != nil {
		log.Fatalf("Error running os.Setenv: %v", err)
	}
	// Best effort to get more logging during tests.
	os.Setenv("GOOGLE_SDK_GO_LOGGING_LEVEL", "debug")
	defer func() {
		if err := os.Unsetenv("GCE_METADATA_HOST"); err != nil {
			log.Fatalf("Error running os.Unsetenv: %v", err)
		}
		os.Unsetenv("GOOGLE_SDK_GO_LOGGING_LEVEL")
	}()

	out := m.Run()
	ts.Close()
	os.Exit(out)
}

type testSrv struct {
	sync.Mutex

	req           []*acpb.StreamAgentMessagesRequest
	reqMx         sync.Mutex
	headers       metadata.MD
	send          chan *acpb.StreamAgentMessagesResponse
	recvErr       chan error
	persistentErr error
	msgStatus     *statuspb.Status
	// streamDone is closed when the current stream's handler returns. Guarded by reqMx.
	streamDone chan struct{}
}

func newTestSrv(*grpc.Server) *testSrv {
	return &testSrv{
		recvErr: make(chan error, 10),
	}
}

func (s *testSrv) StreamAgentMessages(stream acpb.AgentCommunication_StreamAgentMessagesServer) error {
	s.Lock()
	defer s.Unlock()
	// Deferred before close(closed), so it runs after the recv goroutine stops recording requests.
	done := make(chan struct{})
	defer close(done)
	s.reqMx.Lock()
	s.streamDone = done
	s.reqMx.Unlock()
	s.send = make(chan *acpb.StreamAgentMessagesResponse)
	closed := make(chan struct{})
	defer close(closed)

	md, _ := metadata.FromIncomingContext(stream.Context())
	s.headers = md

	respHeaders := map[string]string{
		metadataMessageRateLimit: strconv.Itoa(metadataMessageRateLimitValue),
		metadataBandwidthLimit:   strconv.Itoa(metadataBandwidthLimitValue),
	}
	if err := stream.SetHeader(metadata.New(respHeaders)); err != nil {
		return err
	}

	go func() {
		for {
			rec, err := stream.Recv()
			select {
			case <-closed:
				return
			default:
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					s.recvErr <- nil
					return
				}
				s.recvErr <- err
				return
			}

			s.reqMx.Lock()
			pErr := s.persistentErr
			s.reqMx.Unlock()
			if pErr != nil {
				s.recvErr <- pErr
				return
			}
			s.reqMx.Lock()
			s.req = append(s.req, rec)
			s.reqMx.Unlock()

			switch rec.GetType().(type) {
			case *acpb.StreamAgentMessagesRequest_MessageResponse:
				continue
			}
			statusProto := &statuspb.Status{}
			s.reqMx.Lock()
			if s.msgStatus != nil {
				statusProto = s.msgStatus
			}
			s.reqMx.Unlock()
			resp := &acpb.StreamAgentMessagesResponse{
				MessageId: rec.GetMessageId(),
				Type: &acpb.StreamAgentMessagesResponse_MessageResponse{
					MessageResponse: &acpb.MessageResponse{
						Status: statusProto,
					},
				},
			}
			if err := stream.Send(resp); err != nil {
				log.Printf("Server Send: %v\n", err)
				s.recvErr <- err
				return
			}
		}
	}()

	for {
		select {
		case msg := <-s.send:
			if err := stream.Send(msg); err != nil {
				return err
			}
		case err := <-s.recvErr:
			return err
		}
	}
}

func (s *testSrv) SendAgentMessage(ctx context.Context, req *acpb.SendAgentMessageRequest) (*acpb.SendAgentMessageResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	log.Printf("SendAgentMessage: %v\n", md)
	labels := req.GetMessageBody().GetLabels()
	for k, v := range md {
		if slices.Contains([]string{"authentication", "agent-communication-channel-id", "agent-communication-resource-id"}, k) {
			labels[k] = v[0]
		}
	}
	body := &acpb.MessageBody{
		Labels: labels,
		Body:   req.GetMessageBody().GetBody(),
	}
	return &acpb.SendAgentMessageResponse{MessageBody: body}, nil
}

func createTestSrv(t *testing.T, opts ...grpc.DialOption) (*testSrv, *grpc.ClientConn, error) {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	s := grpc.NewServer()
	t.Cleanup(func() {
		s.GracefulStop()
	})
	srv := newTestSrv(s)
	acpb.RegisterAgentCommunicationServer(s, srv)

	started := make(chan struct{})
	go func() {
		close(started)
		if err := s.Serve(lis); err != nil {
			t.Errorf("Server exited with error: %v", err)
		}
	}()
	// Give goroutine enough time to start
	<-started

	bufDialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	dialOpts := append([]grpc.DialOption{grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	cc, err := grpc.NewClient("passthrough:///bufnet", dialOpts...)
	if err != nil {
		return srv, nil, err
	}

	return srv, cc, nil
}

func createTestSrvVSOCK(t *testing.T) (*testSrv, error) {
	t.Helper()

	origDefaultAllowVSOCK := DefaultAllowVSOCK
	origVsockAvailable := vsockAvailable
	origVsockTarget := vsockTarget

	DefaultAllowVSOCK = true
	vsockAvailable = func() bool { return true }
	vsockTarget = fmt.Sprintf("passthrough:%d:%d", vsock.Local, vsockPort)

	t.Cleanup(func() {
		DefaultAllowVSOCK = origDefaultAllowVSOCK
		vsockAvailable = origVsockAvailable
		vsockTarget = origVsockTarget
	})

	lis, err := vsock.ListenContextID(vsock.Local, vsockPort, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to dial vsock: %w", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("failed to close vsock: %v", err)
		}
	})

	s := grpc.NewServer()
	t.Cleanup(func() {
		s.GracefulStop()
	})
	srv := newTestSrv(s)
	acpb.RegisterAgentCommunicationServer(s, srv)

	started := make(chan struct{})
	go func() {
		close(started)
		if err := s.Serve(lis); err != nil {
			t.Errorf("Server exited with error: %v", err)
		}
	}()
	// Give goroutine enough time to start
	<-started

	return srv, nil
}

func TestGetEndpoint(t *testing.T) {
	metadataInited = false
	if err := metadataInit(); err != nil {
		t.Fatalf("metadataInit() failed: %v", err)
	}

	tests := []struct {
		name     string
		regional bool
		want     string
	}{
		{
			name:     "regional endpoint",
			regional: true,
			want:     "test-region-agentcommunication.googleapis.com.:443",
		},
		{
			name:     "zonal endpoint",
			regional: false,
			want:     "test-region-zone-agentcommunication.googleapis.com.:443",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			endpoint, err := getEndpoint(tc.regional)
			if err != nil {
				t.Fatalf("getEndpoint(%v) returned an unexpected error: %v", tc.regional, err)
			}
			if endpoint != tc.want {
				t.Errorf("getEndpoint(%v) = %v, want: %v", tc.regional, endpoint, tc.want)
			}
		})
	}
}

func TestSendAgentMessage(t *testing.T) {
	ctx := context.Background()
	_, cc, err := createTestSrv(t)
	if err != nil {
		t.Fatalf("createTestCC() failed: %v", err)
	}

	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	got, err := SendAgentMessage(ctx, testChannelID, client, msg)
	if err != nil {
		t.Fatalf("SendAgentMessage returned an unexpected error: %v", err)
	}

	labels := msg.GetLabels()
	labels["authentication"] = "Bearer " + rawToken
	labels["agent-communication-channel-id"] = testChannelID
	labels["agent-communication-resource-id"] = testResourceID
	want := &acpb.SendAgentMessageResponse{MessageBody: &acpb.MessageBody{
		Labels: labels,
		Body:   msg.GetBody(),
	}}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("SendAgentMessage returned an unexpected diff (-want +got):\n%v", diff)
	}
}

func TestSendAgentMessage_VSOCK(t *testing.T) {
	ctx := context.Background()
	_, err := createTestSrvVSOCK(t)
	if err != nil {
		t.Fatalf("createTestCC() failed: %v", err)
	}

	client, err := NewClient(ctx, false)
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	got, err := SendAgentMessage(ctx, testChannelID, client, msg)
	if err != nil {
		t.Fatalf("SendAgentMessage returned an unexpected error: %v", err)
	}

	labels := msg.GetLabels()
	labels["agent-communication-channel-id"] = testChannelID
	want := &acpb.SendAgentMessageResponse{MessageBody: &acpb.MessageBody{
		Labels: labels,
		Body:   msg.GetBody(),
	}}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("SendAgentMessage returned an unexpected diff (-want +got):\n%v", diff)
	}
}

func TestMetadataInit(t *testing.T) {
	ctx := context.Background()
	_, cc, err := createTestSrv(t)
	if err != nil {
		t.Fatalf("createTestCC() failed: %v", err)
	}
	metadataInitMx.Lock()
	protectedZone = ""
	protectedResourceID = ""
	protectedIDToken = nil
	metadataInited = false
	metadataInitMx.Unlock()
	defer func() {
		MetadataInitFunc = initGCEMetadata
		metadataInitMx.Lock()
		metadataInited = false
		metadataInitMx.Unlock()
	}()
	MetadataInitFunc = func() (*MetadataInitData, error) {
		mdData := &MetadataInitData{
			Zone:           "custom-region-zone",
			ResourceID:     "custom-resource-id",
			UniverseDomain: "googleapis.com",
			TokenGetter:    func() (string, error) { return rawToken, nil },
		}
		return mdData, nil
	}
	metadataInit()

	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	got, err := SendAgentMessage(ctx, testChannelID, client, msg)
	if err != nil {
		t.Fatalf("SendAgentMessage returned an unexpected error: %v", err)
	}

	labels := msg.GetLabels()
	labels["authentication"] = "Bearer " + rawToken
	labels["agent-communication-channel-id"] = testChannelID
	labels["agent-communication-resource-id"] = "custom-resource-id"
	want := &acpb.SendAgentMessageResponse{MessageBody: &acpb.MessageBody{
		Labels: labels,
		Body:   msg.GetBody(),
	}}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("SendAgentMessage returned an unexpected diff (-want +got):\n%v", diff)
	}
	ep, err := getEndpoint(false)
	if err != nil {
		t.Fatalf("getEndpoint returned an unexpected error: %v", err)
	}
	if ep != "custom-region-zone-agentcommunication.googleapis.com.:443" {
		t.Errorf("getEndpoint returned an unexpected endpoint: %v", ep)
	}
}

func newTestConnection(ctx context.Context, t *testing.T) (*testSrv, *Connection, error) {
	origDefaultAllowVSOCK := DefaultAllowVSOCK
	DefaultAllowVSOCK = false
	t.Cleanup(func() {
		DefaultAllowVSOCK = origDefaultAllowVSOCK
	})

	metadataInitMx.Lock()
	metadataInited = false
	metadataInitMx.Unlock()
	srv, cc, err := createTestSrv(t)
	if err != nil {
		t.Fatalf("createTestSrv() failed: %v", err)
	}

	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		return nil, nil, err
	}
	conn, err := NewConnection(ctx, testChannelID, client)
	if err != nil {
		return nil, nil, err
	}
	t.Cleanup(func() {
		conn.Close()
	})
	return srv, conn, nil
}

func TestNewConnection(t *testing.T) {
	ctx := context.Background()

	srv, conn, err := newTestConnection(ctx, t)
	if err != nil {
		t.Fatalf("createTestConnection() failed: %v", err)
	}

	if len(srv.req) != 1 {
		t.Fatalf("srv.req = %v, want 1", len(srv.req))
	}

	wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_RegisterConnection{RegisterConnection: &acpb.RegisterConnection{ChannelId: testChannelID, ResourceId: testResourceID}}}
	if diff := cmp.Diff(srv.req[0], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
		t.Errorf("srv.req[0] diff (-want +got):\n%s", diff)
	}

	wantHeaders := map[string][]string{
		"authentication":                  []string{fmt.Sprintf("Bearer %s", rawToken)},
		"agent-communication-channel-id":  []string{"test-channel"},
		"agent-communication-resource-id": []string{"projects/test-project/zones/test-region-zone/instances/test-instance"},
	}
	for k, v := range wantHeaders {
		if !reflect.DeepEqual(srv.headers.Get(k), v) {
			t.Errorf("srv.headers[%s] = %v, want %v", k, srv.headers[k], v)
		}
	}

	if conn.MessageBandwidthLimit() != metadataBandwidthLimitValue {
		t.Errorf("conn.MessageBandwidthLimit() = %v, want %v", conn.MessageBandwidthLimit(), metadataBandwidthLimitValue)
	}
	if conn.MessageRateLimit() != metadataMessageRateLimitValue {
		t.Errorf("conn.MessageRateLimit() = %v, want %v", conn.MessageRateLimit(), metadataMessageRateLimitValue)
	}
}

// endedStream is a client stream the server ended before the client sent RegisterConnection.
// Per grpc.ClientStream, SendMsg then returns io.EOF, and RecvMsg returns any messages the server
// sent before ending the stream, then the stream's status.
type endedStream struct {
	grpc.ClientStream
	sendErr  error
	buffered int // Messages RecvMsg returns before recvErr.
	recvErr  error
}

func (s *endedStream) SendMsg(any) error { return s.sendErr }
func (s *endedStream) RecvMsg(any) error {
	if s.buffered > 0 {
		s.buffered--
		return nil
	}
	return s.recvErr
}

func TestNewConnectionRegisterSendError(t *testing.T) {
	oldSleep := timeSleep
	timeSleep = func(time.Duration) {}
	t.Cleanup(func() { timeSleep = oldSleep })

	tests := []struct {
		name        string
		first       *endedStream
		wantStreams int32
		wantErr     bool
	}{
		{
			name:        "EOFThenUnavailableRetries",
			first:       &endedStream{sendErr: io.EOF, recvErr: status.Error(codes.Unavailable, "")},
			wantStreams: 2,
		},
		{
			name:        "EOFThenResourceExhaustedRetries",
			first:       &endedStream{sendErr: io.EOF, recvErr: status.Error(codes.ResourceExhausted, "")},
			wantStreams: 2,
		},
		{
			name:        "EOFWithBufferedMessageThenUnavailableRetries",
			first:       &endedStream{sendErr: io.EOF, buffered: 1, recvErr: status.Error(codes.Unavailable, "")},
			wantStreams: 2,
		},
		{
			name:        "EOFWithBufferedMessagesThenUnavailableRetries",
			first:       &endedStream{sendErr: io.EOF, buffered: 2, recvErr: status.Error(codes.Unavailable, "")},
			wantStreams: 2,
		},
		{
			name:        "EOFThenRecvEOFFails",
			first:       &endedStream{sendErr: io.EOF, recvErr: io.EOF},
			wantStreams: 1,
			wantErr:     true,
		},
		{
			name:        "EOFThenInternalFails",
			first:       &endedStream{sendErr: io.EOF, recvErr: status.Error(codes.Internal, "")},
			wantStreams: 1,
			wantErr:     true,
		},
		{
			name:        "NonEOFSendErrorFails",
			first:       &endedStream{sendErr: status.Error(codes.Unavailable, "client-side"), recvErr: status.Error(codes.Unavailable, "")},
			wantStreams: 1,
			wantErr:     true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metadataInitMx.Lock()
			metadataInited = false
			metadataInitMx.Unlock()

			var streams atomic.Int32
			interceptor := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				if streams.Add(1) == 1 {
					return tc.first, nil
				}
				return streamer(ctx, desc, cc, method, opts...)
			}

			ctx := t.Context()
			srv, cc, err := createTestSrv(t, grpc.WithStreamInterceptor(interceptor))
			if err != nil {
				t.Fatalf("createTestSrv() failed: %v", err)
			}
			client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
			if err != nil {
				t.Fatalf("NewClient() failed: %v", err)
			}

			conn, err := NewConnection(ctx, testChannelID, client)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("NewConnection() error = %v, want error: %v", err, tc.wantErr)
			}
			if conn != nil {
				defer conn.Close()
			}
			if got := streams.Load(); got != tc.wantStreams {
				t.Errorf("streams created = %d, want %d", got, tc.wantStreams)
			}
			if tc.wantErr {
				return
			}
			srv.reqMx.Lock()
			defer srv.reqMx.Unlock()
			if len(srv.req) != 1 {
				t.Fatalf("srv.req = %v, want 1", len(srv.req))
			}
		})
	}
}

func TestNewConnectionErrors(t *testing.T) {
	metadataInitMx.Lock()
	metadataInited = false
	metadataInitMx.Unlock()

	tests := []struct {
		name        string
		err         error
		expectError bool
	}{
		{
			name:        "ResourceExhausted",
			err:         status.Error(codes.ResourceExhausted, ""),
			expectError: false,
		},
		{
			name:        "Unavailable",
			err:         status.Error(codes.Unavailable, ""),
			expectError: false,
		},
		{
			name:        "Internal",
			err:         status.Error(codes.Internal, ""),
			expectError: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv, cc, err := createTestSrv(t)
			if err != nil {
				t.Fatalf("createTestSrv() failed: %v", err)
			}
			srv.recvErr <- tc.err

			client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
			if err != nil {
				t.Fatalf("NewClient() failed: %v", err)
			}

			conn, err := NewConnection(ctx, testChannelID, client)
			if err != nil {
				if tc.expectError {
					return
				}
				t.Fatalf("NewConnection() failed: %v", err)
			}
			defer conn.Close()
			if tc.expectError {
				t.Fatalf("NewConnection() expected to fail")
			}

			if len(srv.req) != 1 {
				t.Fatalf("srv.req = %v, want 1", len(srv.req))
			}

			wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_RegisterConnection{RegisterConnection: &acpb.RegisterConnection{ChannelId: testChannelID, ResourceId: testResourceID}}}
			if diff := cmp.Diff(srv.req[0], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
				t.Errorf("srv.req[0] diff (-want +got):\n%s", diff)
			}

			wantHeaders := map[string][]string{
				"authentication":                  []string{fmt.Sprintf("Bearer %s", rawToken)},
				"agent-communication-channel-id":  []string{"test-channel"},
				"agent-communication-resource-id": []string{"projects/test-project/zones/test-region-zone/instances/test-instance"},
			}
			for k, v := range wantHeaders {
				if !reflect.DeepEqual(srv.headers.Get(k), v) {
					t.Errorf("srv.headers[%s] = %v, want %v", k, srv.headers[k], v)
				}
			}
		})
	}
}

func newTestConnectionVSOCK(ctx context.Context, t *testing.T) (*testSrv, *Connection, error) {
	t.Helper()
	srv, err := createTestSrvVSOCK(t)
	if err != nil {
		return nil, nil, err
	}

	client, err := NewClient(ctx, false)
	if err != nil {
		return nil, nil, err
	}
	conn, err := NewConnection(ctx, testChannelID, client)
	if err != nil {
		return nil, nil, err
	}
	t.Cleanup(func() {
		conn.Close()
	})
	return srv, conn, nil
}

func TestNewConnection_VSOCK(t *testing.T) {
	ctx := context.Background()

	srv, conn, err := newTestConnectionVSOCK(ctx, t)
	if err != nil {
		t.Fatalf("newTestConnectionVSOCK() failed: %v", err)
	}

	if len(srv.req) != 1 {
		t.Fatalf("srv.req = %v, want 1", len(srv.req))
	}

	wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_RegisterConnection{RegisterConnection: &acpb.RegisterConnection{ChannelId: testChannelID}}}
	if diff := cmp.Diff(srv.req[0], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
		t.Fatalf("srv.req[0] diff (-want +got):\n%s", diff)
	}

	// VSOCK doesn't send authentication or resource ID headers.
	wantHeaders := map[string][]string{
		"agent-communication-channel-id": {"test-channel"},
	}
	for k, v := range wantHeaders {
		if !reflect.DeepEqual(srv.headers.Get(k), v) {
			t.Errorf("srv.headers[%s] = %v, want %v", k, srv.headers[k], v)
		}
	}

	if conn.MessageBandwidthLimit() != metadataBandwidthLimitValue {
		t.Errorf("conn.MessageBandwidthLimit() = %v, want %v", conn.MessageBandwidthLimit(), metadataBandwidthLimitValue)
	}
	if conn.MessageRateLimit() != metadataMessageRateLimitValue {
		t.Errorf("conn.MessageRateLimit() = %v, want %v", conn.MessageRateLimit(), metadataMessageRateLimitValue)
	}
}

func TestNewConnection_ExceededRetries(t *testing.T) {
	oldMaxResource := maxResourceExhaustedRetries
	oldMaxUnavailable := maxUnavailableRetries
	oldSleep := timeSleep
	maxResourceExhaustedRetries = 2
	maxUnavailableRetries = 2
	timeSleep = func(d time.Duration) {}

	// Restore the old values after the test is done.
	defer func() {
		maxResourceExhaustedRetries = oldMaxResource
		maxUnavailableRetries = oldMaxUnavailable
		timeSleep = oldSleep
	}()

	tests := []struct {
		name string
		code codes.Code
	}{
		{
			name: "ResourceExhausted",
			code: codes.ResourceExhausted,
		},
		{
			name: "Unavailable",
			code: codes.Unavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv, cc, err := createTestSrv(t)
			if err != nil {
				t.Fatalf("createTestSrv() failed: %v", err)
			}

			srv.reqMx.Lock()
			srv.persistentErr = status.Error(tc.code, tc.name)
			srv.reqMx.Unlock()

			client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
			if err != nil {
				t.Fatalf("NewClient() failed: %v", err)
			}

			_, err = NewConnection(ctx, testChannelID, client)
			if err == nil {
				t.Fatal("NewConnection() expected to fail due to exceeded retries")
			}
			if !strings.Contains(err.Error(), tc.name) {
				t.Errorf("Unexpected error message: %v", err)
			}
		})
	}
}

func TestSendMessage(t *testing.T) {
	ctx := context.Background()
	srv, conn, err := newTestConnection(ctx, t)
	if err != nil {
		t.Fatalf("newTestConnection() failed: %v", err)
	}

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	if err := conn.SendMessage(msg); err != nil {
		t.Fatalf("SendMessage() failed: %v", err)
	}
	waitForRequests(t, srv, 2)

	if len(srv.req) != 2 {
		t.Fatalf("srv.req = %v, want 2", len(srv.req))
	}

	wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_MessageBody{MessageBody: msg}}
	if diff := cmp.Diff(srv.req[1], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
		t.Errorf("srv.req[1] diff (-want +got):\n%s", diff)
	}
}

func TestSendMessage_VSOCK(t *testing.T) {
	ctx := context.Background()

	srv, conn, err := newTestConnectionVSOCK(ctx, t)
	if err != nil {
		t.Fatalf("newTestConnectionVSOCK() failed: %v", err)
	}

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	if err := conn.SendMessage(msg); err != nil {
		t.Fatalf("SendMessage() failed: %v", err)
	}
	waitForRequests(t, srv, 2)

	if len(srv.req) != 2 {
		t.Fatalf("srv.req = %v, want 2", len(srv.req))
	}

	wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_MessageBody{MessageBody: msg}}
	if diff := cmp.Diff(srv.req[1], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
		t.Errorf("srv.req[1] diff (-want +got):\n%s", diff)
	}
}

func TestSendMessage_ClosedConnection(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		expectError bool
	}{
		{
			name:        "EOF",
			err:         nil,
			expectError: false,
		},
		{
			name:        "Canceled",
			err:         status.Error(codes.Canceled, ""),
			expectError: false,
		},
		{
			name:        "DeadlineExceeded",
			err:         status.Error(codes.DeadlineExceeded, ""),
			expectError: false,
		},
		{
			name:        "ResourceExhausted",
			err:         status.Error(codes.ResourceExhausted, ""),
			expectError: false,
		},
		{
			name:        "Unavailable",
			err:         status.Error(codes.Unavailable, ""),
			expectError: false,
		},
		{
			name:        "Internal",
			err:         status.Error(codes.Internal, ""),
			expectError: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv, conn, err := newTestConnection(ctx, t)
			if err != nil {
				t.Fatalf("newTestConnection() failed: %v", err)
			}
			conn.timeToWaitForResp = 100 * time.Millisecond

			// Lock the recv loop.
			srv.send <- &acpb.StreamAgentMessagesResponse{Type: &acpb.StreamAgentMessagesResponse_MessageBody{}}
			waitForRequests(t, srv, 2)
			// Close the connection server side, client should not autoreconnect because it is blocked on recv.
			srv.reqMx.Lock()
			streamDone := srv.streamDone
			srv.reqMx.Unlock()
			srv.recvErr <- tc.err
			// recvErr is buffered, so wait for the server handler to return. Otherwise the message
			// below can still reach the old stream.
			<-streamDone

			// Should wait for reconnect.
			msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
			sendErr := make(chan error)
			started := make(chan struct{})
			go func() {
				close(started)
				sendErr <- conn.SendMessage(msg)
			}()
			<-started

			// Should only have 2 messages, register and the ack.
			srv.reqMx.Lock()
			if len(srv.req) != 2 {
				t.Fatalf("srv.req = %v, want 2", len(srv.req))
			}
			srv.req = nil
			srv.reqMx.Unlock()

			// Unblock recv
			if _, err := conn.Receive(); err != nil {
				t.Fatalf("Receive() failed: %v", err)
			}

			// Wait for resend.
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case err := <-sendErr:
				if err != nil && !tc.expectError {
					t.Fatalf("SendMessage() failed: %v", err)
				}
				if tc.expectError {
					if err == nil {
						t.Fatalf("SendMessage() expected to fail")
					}
					return
				}
			case <-timer.C:
				t.Fatalf("SendMessage() timed out")
			}

			// Should have 2 more messages now, register and the send.
			srv.reqMx.Lock()
			defer srv.reqMx.Unlock()
			if len(srv.req) != 2 {
				t.Fatalf("srv.req = %v, want 2", len(srv.req))
			}
			wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_MessageBody{MessageBody: msg}}
			if diff := cmp.Diff(srv.req[1], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
				t.Errorf("srv.req[1] diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestClose(t *testing.T) {
	ctx := context.Background()
	lis := bufconn.Listen(bufSize)
	s := grpc.NewServer()
	defer s.GracefulStop()
	srv := newTestSrv(s)
	acpb.RegisterAgentCommunicationServer(s, srv)

	go func() {
		if err := s.Serve(lis); err != nil {
			t.Errorf("Server exited with error: %v", err)
		}
	}()

	bufDialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	cc, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}

	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	conn, err := NewConnection(ctx, testChannelID, client)
	if err != nil {
		t.Fatalf("NewConnection() failed: %v", err)
	}

	// Close the connection client side.
	conn.Close()
	// We expect these both to fail with ErrConnectionClosed.
	_, err = conn.Receive()
	if !errors.Is(err, ErrConnectionClosed) {
		t.Fatalf("Receive() unexpected err: %v", err)
	}
	err = conn.SendMessage(&acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}})
	if !errors.Is(err, ErrConnectionClosed) {
		t.Fatalf("SendMessage() unexpected err: %v", err)
	}

	// Create a new connection using the same client, this should work.
	conn, err = NewConnection(ctx, testChannelID, client)
	if err != nil {
		t.Fatalf("NewConnection() failed: %v", err)
	}
	conn.Close()

	// Create a new connection using a closed client, this should fail.
	client.Close()
	_, err = NewConnection(ctx, testChannelID, client)
	if err == nil {
		t.Fatal("NewConnection() expected to fail")
	}

	// Create a new connection with a new client, this should work
	t.Logf("Creating new client and a new connection")
	cc, err = grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	client, err = NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}
	conn, err = NewConnection(ctx, testChannelID, client)
	if err != nil {
		t.Fatalf("NewConnection() failed: %v", err)
	}
	defer conn.Close()

	// Closing server stream, connection should auto reconnect.
	srv.recvErr <- nil
	waitForRequests(t, srv, 2)
	err = conn.SendMessage(&acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}})
	if err != nil {
		t.Fatalf("SendMessage() failed: %v", err)
	}
}

func TestReceive(t *testing.T) {
	ctx := context.Background()
	srv, conn, err := newTestConnection(ctx, t)
	if err != nil {
		t.Fatalf("createTestConnection() failed: %v", err)
	}
	body := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	srv.send <- &acpb.StreamAgentMessagesResponse{MessageId: "test-message-id", Type: &acpb.StreamAgentMessagesResponse_MessageBody{MessageBody: body}}

	msg, err := conn.Receive()
	if err != nil {
		t.Fatalf("Receive() failed: %v", err)
	}
	if diff := cmp.Diff(msg, body, protocmp.Transform(), cmpopts.IgnoreUnexported()); diff != "" {
		t.Errorf("Receive() diff (-want +got):\n%s", diff)
	}
}

func TestGetIdentityToken(t *testing.T) {
	if err := metadataInit(); err != nil {
		t.Fatalf("metadataInit() failed: %v", err)
	}
	// Setup Token
	protectedIDToken.Lock()
	originalExp := protectedIDToken.expTime
	originalRaw := protectedIDToken.raw
	future := time.Now().Add(time.Hour)
	protectedIDToken.expTime = &future
	protectedIDToken.raw = "first-token"
	protectedIDToken.Unlock()
	defer func() {
		protectedIDToken.Lock()
		protectedIDToken.expTime = originalExp
		protectedIDToken.raw = originalRaw
		protectedIDToken.Unlock()
	}()

	// Validate raw token is returned if exp is in the future.
	token, err := getIdentityToken()
	if err != nil {
		t.Fatalf("getIdentityToken() failed: %v", err)
	}
	if token != "first-token" {
		t.Errorf("idToken.raw = %v, want first-token", token)
	}

	// Validate token is refreshed if exp is in the past.
	past := time.Now().Add(-time.Hour)
	protectedIDToken.Lock()
	protectedIDToken.expTime = &past
	protectedIDToken.Unlock()
	token, err = getIdentityToken()
	if err != nil {
		t.Fatalf("getIdentityToken() failed: %v", err)
	}
	if token != rawToken {
		t.Errorf("idToken.raw = %v, want %v", token, rawToken)
	}
}

func waitForRequests(t *testing.T, srv *testSrv, expectedCount int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	for {
		srv.reqMx.Lock()
		count := len(srv.req)
		srv.reqMx.Unlock()

		if count >= expectedCount {
			return
		}

		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %d requests, got %d", expectedCount, count)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestSendMessageNoRetry(t *testing.T) {
	ctx := context.Background()
	srv, conn, err := newTestConnection(ctx, t)
	if err != nil {
		t.Fatalf("newTestConnection() failed: %v", err)
	}

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}
	if err := conn.SendMessageNoRetry(msg); err != nil {
		t.Fatalf("SendMessageNoRetry() failed: %v", err)
	}
	waitForRequests(t, srv, 2)

	if len(srv.req) != 2 {
		t.Fatalf("srv.req = %v, want 2", len(srv.req))
	}

	wantReq := &acpb.StreamAgentMessagesRequest{Type: &acpb.StreamAgentMessagesRequest_MessageBody{MessageBody: msg}}
	if diff := cmp.Diff(srv.req[1], wantReq, protocmp.Transform(), cmpopts.IgnoreUnexported(), protocmp.IgnoreFields(&acpb.StreamAgentMessagesRequest{}, "message_id")); diff != "" {
		t.Errorf("srv.req[1] diff (-want +got):\n%s", diff)
	}
}

func TestSendMessageNoRetry_ResourceExhausted(t *testing.T) {
	ctx := context.Background()
	srv, conn, err := newTestConnection(ctx, t)
	if err != nil {
		t.Fatalf("newTestConnection() failed: %v", err)
	}

	srv.reqMx.Lock()
	srv.msgStatus = &statuspb.Status{
		Code:    int32(codes.ResourceExhausted),
		Message: "rate limit exceeded",
	}
	srv.reqMx.Unlock()

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}

	// Record time to verify it returns immediately without backing off.
	start := time.Now()
	err = conn.SendMessageNoRetry(msg)
	duration := time.Since(start)

	if err == nil {
		t.Fatal("SendMessageNoRetry() expected to fail with ResourceExhausted")
	}
	if !errors.Is(err, ErrResourceExhausted) {
		t.Fatalf("SendMessageNoRetry() returned unexpected error: %v, want %v", err, ErrResourceExhausted)
	}

	// Since we disabled retries, SendMessageNoRetry should return in < 100ms.
	if duration > 100*time.Millisecond {
		t.Errorf("SendMessageNoRetry() took %v, expected it to fail immediately (< 100ms)", duration)
	}
}

func TestSendMessage_ResourceExhausted(t *testing.T) {
	oldSleep := timeSleep
	timeSleep = func(time.Duration) {}
	defer func() { timeSleep = oldSleep }()

	ctx := context.Background()
	srv, conn, err := newTestConnection(ctx, t)
	if err != nil {
		t.Fatalf("newTestConnection() failed: %v", err)
	}

	srv.reqMx.Lock()
	srv.msgStatus = &statuspb.Status{
		Code:    int32(codes.ResourceExhausted),
		Message: "rate limit exceeded",
	}
	srv.reqMx.Unlock()

	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}

	// Every attempt is rejected, so the error must be returned once retries are exhausted.
	err = conn.SendMessage(msg)
	if !errors.Is(err, ErrResourceExhausted) {
		t.Fatalf("SendMessage() returned unexpected error: %v, want %v", err, ErrResourceExhausted)
	}
}

func TestConnectionClosePreservesFirstError(t *testing.T) {
	firstErr := errors.New("first close error")
	secondErr := errors.New("second close error")

	// callerManagedClient is false with a nil client to verify the nil guard in close.
	conn := &Connection{
		closed:   make(chan struct{}),
		messages: make(chan *acpb.MessageBody),
	}

	conn.close(firstErr)
	conn.close(secondErr)
	conn.Close()

	select {
	case <-conn.closed:
	default:
		t.Fatal("conn.closed channel is still open after conn.close()")
	}

	if got := conn.getCloseErr(); !errors.Is(got, firstErr) {
		t.Errorf("conn.getCloseErr() = %v, want %v", got, firstErr)
	}
	if _, err := conn.Receive(); !errors.Is(err, firstErr) {
		t.Errorf("conn.Receive() error = %v, want error wrapping %v", err, firstErr)
	}
}

// silenceLogger redirects package logger output through its internal mutex
// instead of mutating unsynchronized global DebugLogging.
func silenceLogger(t *testing.T) {
	t.Helper()
	origOut := logger.Writer()
	origFlags := logger.Flags()
	logger.SetOutput(io.Discard)
	logger.SetFlags(0)
	t.Cleanup(func() {
		logger.SetFlags(origFlags)
		logger.SetOutput(origOut)
	})
}

func waitForChan(ctx context.Context, t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func TestConnectionCloseConcurrent(t *testing.T) {
	silenceLogger(t)

	const (
		iterations = 500
		closers    = 8
		readers    = 8
	)

	for iter := 0; iter < iterations; iter++ {
		// callerManagedClient is false with a nil client to also cover the nil-client guard concurrently.
		conn := &Connection{
			closed:   make(chan struct{}),
			messages: make(chan *acpb.MessageBody),
		}

		closeErrs := make([]error, closers)
		for i := 0; i < closers-1; i++ {
			closeErrs[i] = fmt.Errorf("close error %d", i)
		}
		closeErrs[closers-1] = ErrConnectionClosed

		start := make(chan struct{})
		var readersReady sync.WaitGroup
		readersReady.Add(readers)

		readerErrs := make([]error, readers)
		var wg sync.WaitGroup
		for i := 0; i < readers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				readersReady.Done()
				<-conn.closed
				readerErrs[idx] = conn.getCloseErr()
			}(i)
		}

		for i := 0; i < closers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				if idx == closers-1 {
					conn.Close()
					return
				}
				conn.close(closeErrs[idx])
			}(i)
		}

		readersReady.Wait()
		close(start)
		wg.Wait()

		finalErr := conn.getCloseErr()
		if finalErr == nil {
			t.Fatalf("iter %d: conn.getCloseErr() = nil, want non-nil error", iter)
		}
		matched := false
		for _, candidate := range closeErrs {
			if errors.Is(finalErr, candidate) {
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("iter %d: conn.getCloseErr() = %v, want one of %v", iter, finalErr, closeErrs)
		}
		for i, gotErr := range readerErrs {
			if gotErr == nil {
				t.Fatalf("iter %d reader %d: conn.getCloseErr() after <-conn.closed = nil, want %v", iter, i, finalErr)
			}
			if !errors.Is(gotErr, finalErr) {
				t.Errorf("iter %d reader %d: conn.getCloseErr() = %v, want %v", iter, i, gotErr, finalErr)
			}
		}
	}
}

func TestConnectionCloseOwnedClientConcurrent(t *testing.T) {
	ctx := t.Context()

	_, cc, err := createTestSrv(t)
	if err != nil {
		t.Fatalf("createTestSrv() failed: %v", err)
	}
	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	// callerManagedClient defaults to false so close exercises c.client.Close().
	conn := &Connection{
		closed: make(chan struct{}),
		client: client,
	}

	const closers = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < closers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			conn.Close()
		}()
	}
	close(start)
	wg.Wait()

	if got := conn.getCloseErr(); !errors.Is(got, ErrConnectionClosed) {
		t.Errorf("conn.getCloseErr() = %v, want %v", got, ErrConnectionClosed)
	}
	checkCtx, checkCancel := context.WithCancel(ctx)
	defer checkCancel()
	if _, err := client.StreamAgentMessages(checkCtx); err == nil {
		t.Errorf("client.StreamAgentMessages() after conn.Close() = nil, want closed-client error")
	}
}

// concurrentCloseStream succeeds on the initial RegisterConnection handshake and then
// synchronizes a subsequent SendMsg returning io.EOF with RecvMsg returning recvErr.
type concurrentCloseStream struct {
	grpc.ClientStream
	sendCount     atomic.Int32
	recvCount     atomic.Int32
	sendReadyOnce sync.Once
	sendReady     chan struct{}
	recvReadyOnce sync.Once
	recvReady     chan struct{}
	release       chan struct{}
	recvErr       error
	closeSendOnce sync.Once
	closeSendDone chan struct{}
}

func newConcurrentCloseStream(recvErr error) *concurrentCloseStream {
	return &concurrentCloseStream{
		sendReady:     make(chan struct{}),
		recvReady:     make(chan struct{}),
		release:       make(chan struct{}),
		recvErr:       recvErr,
		closeSendDone: make(chan struct{}),
	}
}

func (s *concurrentCloseStream) Header() (metadata.MD, error) { return metadata.MD{}, nil }

func (s *concurrentCloseStream) CloseSend() error {
	s.closeSendOnce.Do(func() {
		close(s.closeSendDone)
	})
	return nil
}

func (s *concurrentCloseStream) SendMsg(any) error {
	if s.sendCount.Add(1) == 1 {
		return nil
	}
	s.sendReadyOnce.Do(func() {
		close(s.sendReady)
	})
	<-s.release
	return io.EOF
}

func (s *concurrentCloseStream) RecvMsg(any) error {
	if s.recvCount.Add(1) == 1 {
		return nil
	}
	s.recvReadyOnce.Do(func() {
		close(s.recvReady)
	})
	<-s.release
	return s.recvErr
}

func TestStreamSendAndRecvConcurrentClose(t *testing.T) {
	silenceLogger(t)

	origDefaultAllowVSOCK := DefaultAllowVSOCK
	DefaultAllowVSOCK = false
	t.Cleanup(func() {
		DefaultAllowVSOCK = origDefaultAllowVSOCK
	})

	metadataInitMx.Lock()
	metadataInited = false
	metadataInitMx.Unlock()

	var (
		mu            sync.Mutex
		currentStream *concurrentCloseStream
	)
	interceptor := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		mu.Lock()
		st := currentStream
		mu.Unlock()
		return st, nil
	}

	ctx := t.Context()

	_, cc, err := createTestSrv(t, grpc.WithStreamInterceptor(interceptor))
	if err != nil {
		t.Fatalf("createTestSrv() failed: %v", err)
	}
	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("client.Close() failed: %v", err)
		}
	})

	const iterations = 25
	msg := &acpb.MessageBody{Labels: map[string]string{"key": "value"}, Body: &apb.Any{Value: []byte("test-body")}}

	for iter := 0; iter < iterations; iter++ {
		func() {
			wantErr := status.Error(codes.Internal, fmt.Sprintf("stream failed %d", iter))
			st := newConcurrentCloseStream(wantErr)
			mu.Lock()
			currentStream = st
			mu.Unlock()

			conn, err := NewConnection(ctx, testChannelID, client)
			if err != nil {
				t.Fatalf("iter %d: NewConnection() failed: %v", iter, err)
			}
			// Keep waitForResponse above the synchronization wait budget so TSAN/CPU contention
			// cannot trigger ErrMessageTimeout before st.release fires.
			conn.timeToWaitForResp = 10 * time.Second

			var releaseOnce sync.Once
			release := func() {
				releaseOnce.Do(func() {
					close(st.release)
				})
			}
			defer func() {
				release()
				conn.Close()
			}()

			waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
			defer waitCancel()

			waitForChan(waitCtx, t, st.recvReady, fmt.Sprintf("iter %d: stream.Recv to start", iter))

			sendErrCh := make(chan error, 1)
			go func() {
				sendErrCh <- conn.SendMessageNoRetry(msg)
			}()

			waitForChan(waitCtx, t, st.sendReady, fmt.Sprintf("iter %d: stream.Send to start", iter))

			// Release streamSend (io.EOF) and recv (codes.Internal) simultaneously.
			release()

			waitForChan(waitCtx, t, conn.closed, fmt.Sprintf("iter %d: conn.closed", iter))
			waitForChan(waitCtx, t, st.closeSendDone, fmt.Sprintf("iter %d: stream.CloseSend", iter))

			var gotSendErr error
			select {
			case gotSendErr = <-sendErrCh:
			case <-waitCtx.Done():
				t.Fatalf("iter %d: timed out waiting for SendMessageNoRetry to return", iter)
			}

			if !errors.Is(gotSendErr, wantErr) {
				t.Errorf("iter %d: SendMessageNoRetry() error = %v, want error wrapping %v", iter, gotSendErr, wantErr)
			}
			if gotCloseErr := conn.getCloseErr(); !errors.Is(gotCloseErr, wantErr) {
				t.Errorf("iter %d: conn.getCloseErr() = %v, want %v", iter, gotCloseErr, wantErr)
			}
		}()
	}
}

type fakeAckStream struct {
	grpc.ClientStream
	sendErr error
}

func (s *fakeAckStream) Send(*acpb.StreamAgentMessagesRequest) error { return s.sendErr }
func (*fakeAckStream) Recv() (*acpb.StreamAgentMessagesResponse, error) {
	return nil, io.EOF
}
func (*fakeAckStream) CloseSend() error { return nil }

func TestSendExitClosesStream(t *testing.T) {
	conn := &Connection{
		closed: make(chan struct{}),
		sends:  make(chan *acpb.StreamAgentMessagesRequest),
	}
	streamClosed := make(chan struct{})
	var streamCloseOnce sync.Once
	closeStream := func() {
		streamCloseOnce.Do(func() {
			close(streamClosed)
		})
	}
	streamSendLock := make(chan struct{}, 1)
	stream := &fakeAckStream{}

	sendDone := make(chan struct{})
	go func() {
		defer close(sendDone)
		conn.send(streamClosed, closeStream, streamSendLock, stream)
	}()

	conn.Close()

	waitCtx, waitCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer waitCancel()
	waitForChan(waitCtx, t, sendDone, "send goroutine to exit after conn.Close()")
	waitForChan(waitCtx, t, streamClosed, "streamClosed after send goroutine exited")

	// send's defer holds streamSendLock permanently; streamSend must still return via <-streamClosed.
	errCh := make(chan error, 1)
	go func() {
		errCh <- conn.streamSend(&acpb.StreamAgentMessagesRequest{MessageId: "ack"}, streamClosed, closeStream, streamSendLock, stream)
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Errorf("conn.streamSend() after send exit = nil, want non-nil error")
		}
	case <-waitCtx.Done():
		t.Fatalf("conn.streamSend() deadlocked after send exited")
	}
}

func TestRecvErrorClosesOldStreamOnReconnect(t *testing.T) {
	silenceLogger(t)

	origDefaultAllowVSOCK := DefaultAllowVSOCK
	DefaultAllowVSOCK = false
	t.Cleanup(func() {
		DefaultAllowVSOCK = origDefaultAllowVSOCK
	})

	metadataInitMx.Lock()
	metadataInited = false
	metadataInitMx.Unlock()

	firstStream := newConcurrentCloseStream(io.EOF)
	secondStream := newConcurrentCloseStream(status.Error(codes.Internal, "test teardown"))

	var (
		firstReleaseOnce  sync.Once
		secondReleaseOnce sync.Once
	)
	releaseFirst := func() {
		firstReleaseOnce.Do(func() {
			close(firstStream.release)
		})
	}
	releaseSecond := func() {
		secondReleaseOnce.Do(func() {
			close(secondStream.release)
		})
	}

	var streamNum atomic.Int32
	interceptor := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		switch streamNum.Add(1) {
		case 1:
			return firstStream, nil
		case 2:
			return secondStream, nil
		default:
			return nil, status.Error(codes.Internal, "unexpected stream creation")
		}
	}

	ctx := t.Context()

	_, cc, err := createTestSrv(t, grpc.WithStreamInterceptor(interceptor))
	if err != nil {
		t.Fatalf("createTestSrv() failed: %v", err)
	}
	client, err := NewClient(ctx, false, option.WithGRPCConn(cc))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("client.Close() failed: %v", err)
		}
	})

	conn, err := NewConnection(ctx, testChannelID, client)
	if err != nil {
		t.Fatalf("NewConnection() failed: %v", err)
	}
	defer func() {
		releaseFirst()
		releaseSecond()
		conn.Close()
	}()

	waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
	defer waitCancel()

	waitForChan(waitCtx, t, firstStream.recvReady, "first stream Recv to start")

	// Trigger a reconnectable EOF on the first stream while keeping the connection open.
	releaseFirst()

	waitForChan(waitCtx, t, secondStream.recvReady, "reconnect to establish second stream")
	waitForChan(waitCtx, t, firstStream.closeSendDone, "first stream CloseSend after recv error")

	select {
	case <-conn.closed:
		t.Fatal("conn.closed closed during reconnect on io.EOF")
	default:
	}

	conn.Close()
	releaseSecond()
	waitForChan(waitCtx, t, secondStream.closeSendDone, "second stream CloseSend after conn.Close()")
}

func TestStreamSendEOFClosesStream(t *testing.T) {
	conn := &Connection{
		closed: make(chan struct{}),
	}
	streamClosed := make(chan struct{})
	var streamCloseOnce sync.Once
	closeStream := func() {
		streamCloseOnce.Do(func() {
			close(streamClosed)
		})
	}
	streamSendLock := make(chan struct{}, 1)
	req := &acpb.StreamAgentMessagesRequest{MessageId: "msg-eof"}

	err := conn.streamSend(req, streamClosed, closeStream, streamSendLock, &fakeAckStream{sendErr: io.EOF})
	if !errors.Is(err, ErrConnectionClosed) {
		t.Fatalf("conn.streamSend(io.EOF) error = %v, want %v", err, ErrConnectionClosed)
	}
	select {
	case <-streamClosed:
	default:
		t.Fatal("streamClosed channel is still open after streamSend received io.EOF")
	}

	// With streamSendLock unheld, streamSend must still deterministically reject a closed stream.
	if err := conn.streamSend(req, streamClosed, closeStream, streamSendLock, &fakeAckStream{}); err == nil {
		t.Errorf("conn.streamSend() with closed stream and unheld lock = nil, want non-nil error")
	}

	// Hold streamSendLock to also verify the blocking select <-streamClosed short-circuit path.
	streamSendLock <- struct{}{}
	defer func() { <-streamSendLock }()
	if err := conn.streamSend(req, streamClosed, closeStream, streamSendLock, &fakeAckStream{}); err == nil {
		t.Errorf("conn.streamSend() with closed stream and held lock = nil, want non-nil error")
	}
}

func TestAcknowledgeMessageConcurrentClose(t *testing.T) {
	silenceLogger(t)

	const (
		iterations = 200
		workers    = 4
	)

	for iter := 0; iter < iterations; iter++ {
		wantErr := fmt.Errorf("connection closed iter %d", iter)
		conn := &Connection{
			closed: make(chan struct{}),
		}
		streamClosed := make(chan struct{})
		var streamCloseOnce sync.Once
		closeStream := func() {
			streamCloseOnce.Do(func() {
				close(streamClosed)
			})
		}
		streamSendLock := make(chan struct{}, 1)
		stream := &fakeAckStream{}

		start := make(chan struct{})
		workerErrs := make([]error, workers)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				for {
					if err := conn.acknowledgeMessage("msg-id", streamClosed, closeStream, streamSendLock, stream); err != nil {
						workerErrs[idx] = err
						return
					}
				}
			}(i)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			conn.close(wantErr)
		}()

		close(start)
		wg.Wait()

		for i, gotErr := range workerErrs {
			if !errors.Is(gotErr, wantErr) {
				t.Errorf("iter %d worker %d: acknowledgeMessage() error = %v, want error wrapping %v", iter, i, gotErr, wantErr)
			}
		}

		// Calling acknowledgeMessage after close has completed must also return the wrapped close error.
		if gotErr := conn.acknowledgeMessage("msg-after-close", streamClosed, closeStream, streamSendLock, stream); !errors.Is(gotErr, wantErr) {
			t.Errorf("iter %d: acknowledgeMessage() after close error = %v, want error wrapping %v", iter, gotErr, wantErr)
		}
	}
}
