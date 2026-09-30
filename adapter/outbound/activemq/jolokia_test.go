package activemq

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/xvlet/amqcli/config"
)

func TestJolokiaClient_GetJVMStats_FullSuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=Memory"},
				"value": {
					"HeapMemoryUsage": {"used": 1048576, "max": 2097152},
					"NonHeapMemoryUsage": {"used": 524288}
				}
			},
			{
				"request": {"mbean": "java.lang:type=Threading"},
				"value": {
					"ThreadCount": 42,
					"PeakThreadCount": 50
				}
			},
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"OpenFileDescriptorCount": 128,
					"MaxFileDescriptorCount": 1048576
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("GetJVMStats returned unexpected error: %v", err)
	}

	if stats.HeapMemoryUsed != 1048576 || stats.HeapMemoryMax != 2097152 {
		t.Errorf("Heap memory mismatch: got used=%d, max=%d", stats.HeapMemoryUsed, stats.HeapMemoryMax)
	}
	if stats.NonHeapMemoryUsed != 524288 {
		t.Errorf("Non-heap memory mismatch: got used=%d", stats.NonHeapMemoryUsed)
	}
	if stats.ThreadCount != 42 || stats.PeakThreadCount != 50 {
		t.Errorf("Thread count mismatch: got current=%d, peak=%d", stats.ThreadCount, stats.PeakThreadCount)
	}
	if stats.OpenFileDescriptorCount != 128 || stats.MaxFileDescriptorCount != 1048576 {
		t.Errorf("File descriptor count mismatch: got open=%d, max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_EmptyOrMissingOS(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=Memory"},
				"value": {
					"HeapMemoryUsage": {"used": 1048576, "max": 2097152}
				}
			},
			{
				"request": {"mbean": "java.lang:type=Threading"},
				"value": {
					"ThreadCount": 10
				}
			},
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": null
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.OpenFileDescriptorCount != 0 || stats.MaxFileDescriptorCount != 0 {
		t.Errorf("expected 0 for missing OS attributes, got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_FloatFDConversion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"OpenFileDescriptorCount": 256.0,
					"MaxFileDescriptorCount": 65536.0
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.OpenFileDescriptorCount != 256 || stats.MaxFileDescriptorCount != 65536 {
		t.Errorf("failed to parse float FD numbers: got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_InvalidJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`not json`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("expected error on invalid JSON, got nil")
	}
}

func TestJolokiaClient_GetJVMStats_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("expected error on HTTP 500 status, got nil")
	}
}

func TestJolokiaClient_GetJVMStats_IndividualErrorResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		// Individual error for OS MBean (e.g. unsupported platform)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=Memory"},
				"value": {
					"HeapMemoryUsage": {"used": 1024, "max": 2048}
				}
			},
			{
				"request": {"mbean": "java.lang:type=Threading"},
				"value": {
					"ThreadCount": 5
				}
			},
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"status": 404,
				"error": "javax.management.InstanceNotFoundException"
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.HeapMemoryUsed != 1024 {
		t.Errorf("expected HeapMemoryUsed 1024, got %d", stats.HeapMemoryUsed)
	}
	if stats.OpenFileDescriptorCount != 0 || stats.MaxFileDescriptorCount != 0 {
		t.Errorf("expected 0 for failed OS MBean, got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_NegativeFDs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"OpenFileDescriptorCount": -1,
					"MaxFileDescriptorCount": -1
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.OpenFileDescriptorCount != 0 || stats.MaxFileDescriptorCount != 0 {
		t.Errorf("expected negative FDs to be ignored (remain 0), got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_SingleObjectResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		// Error object returned instead of array
		_, _ = w.Write([]byte(`{
			"status": 500,
			"error": "internal error"
		}`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("expected error when single object error returned instead of array, got nil")
	}
}
