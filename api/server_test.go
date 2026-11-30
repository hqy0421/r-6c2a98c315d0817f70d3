package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"metricferry/identity"
	"metricferry/sampler"
	"metricferry/service"
)

func TestHTTPIngestRejectsUnknownFieldsAndServesDiagnostics(t *testing.T) {
	svc, err := service.Open(service.DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	server := NewServer(svc, nil)
	request := httptest.NewRequest(http.MethodPost, "/v1/clock-anchors", bytes.NewBufferString(`{"node":"n","epoch":1,"unknown":true}`))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status %d", recorder.Code)
	}
	request = httptest.NewRequest(http.MethodGet, "/v1/diagnostics", nil)
	recorder = httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d", recorder.Code)
	}
}

func TestHTTPWorkflow(t *testing.T) {
	svc, err := service.Open(service.DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	server := NewServer(svc, nil)
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	postJSON(t, server, "/v1/clock-anchors", sampler.ClockAnchor{Node: "n", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}, http.StatusCreated)
	postJSON(t, server, "/v1/instances", identity.Instance{Key: identity.InstanceKey{Node: "n", CgroupID: 1, Generation: 1}, Name: "app", StartedAt: base, Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "p", ControllerUID: "c", ContainerName: "app"}}, http.StatusCreated)
	samples := []sampler.RawSample{
		{Node: "n", CgroupID: 1, ObservedAt: base, ReceivedAt: base, Sequence: 1, BatchID: "b", ClockAnchorEpoch: 1},
		{Node: "n", CgroupID: 1, ObservedAt: base.Add(time.Second), ReceivedAt: base.Add(time.Second), CPUUsageNanos: uint64(time.Second), MemoryBytes: 100, WorkingSetBytes: 90, Sequence: 2, BatchID: "b", ClockAnchorEpoch: 1},
	}
	postJSON(t, server, "/v1/samples:ingest", sampler.Batch{Node: "n", ID: "b", FirstSeq: 1, LastSeq: 2, Samples: samples, Final: true}, http.StatusCreated)
	url := "/v1/metrics/controller/c?start=" + base.Format(time.RFC3339Nano) + "&end=" + base.Add(time.Second).Format(time.RFC3339Nano) + "&min_coverage=1"
	request := httptest.NewRequest(http.MethodGet, url, nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func postJSON(t *testing.T, server *Server, path string, value any, expected int) {
	t.Helper()
	payload, _ := json.Marshal(value)
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	if recorder.Code != expected {
		t.Fatalf("post %s status=%d body=%s", path, recorder.Code, recorder.Body.String())
	}
}
