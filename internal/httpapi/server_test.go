package httpapi

import "testing"

func TestValidateCreateTaskRequest(t *testing.T) {
	tests := []struct {
		name    string
		req     createTaskRequest
		wantErr bool
	}{
		{
			name: "valid shell task",
			req: createTaskRequest{
				Name:    "hello",
				Type:    "shell",
				Payload: []byte(`{"cmd":"echo","args":["ok"]}`),
			},
		},
		{
			name: "valid http task",
			req: createTaskRequest{
				Name:    "ping",
				Type:    "http",
				Payload: []byte(`{"url":"https://httpbin.org/get","method":"GET"}`),
			},
		},
		{
			name: "invalid type",
			req: createTaskRequest{
				Name:    "bad",
				Type:    "noop",
				Payload: []byte(`{"x":1}`),
			},
			wantErr: true,
		},
		{
			name: "missing shell cmd",
			req: createTaskRequest{
				Name:    "bad-shell",
				Type:    "shell",
				Payload: []byte(`{"args":["ok"]}`),
			},
			wantErr: true,
		},
		{
			name: "missing http url",
			req: createTaskRequest{
				Name:    "bad-http",
				Type:    "http",
				Payload: []byte(`{"method":"GET"}`),
			},
			wantErr: true,
		},
		{
			name: "negative attempts",
			req: createTaskRequest{
				Name:        "bad",
				Type:        "shell",
				Payload:     []byte(`{"cmd":"echo"}`),
				MaxAttempts: -1,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCreateTaskRequest(tt.req)
			if tt.wantErr && err == nil {
				t.Fatalf("expected error but got nil")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("expected nil error, got %v", err)
			}
		})
	}
}
