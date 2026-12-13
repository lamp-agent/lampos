package app

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The creator console and Lumi have separate data paths. Keep legacy cases,
// sparse intermediate checks and combined tool/check cases byte-for-byte
// intact through the BFF. Only the gateway validates and normalizes them.
func TestCreatorControlThroughBFF(t *testing.T) {
	const agent = "/agents/reviewer"
	const job = agent + "/eval-jobs/d96d5955-5e4c-46fb-a2f7-2d689171a29e"
	const suites = agent + "/eval-suites"
	const apps = "/developer/apps/test-app"
	const op = "24ebc03f-f834-4900-aa04-f897f4469be1"
	const fixture = `[
		{"id":"a","prompt":"Check order","followups":["Confirm"],
		 "tool_calls":[{"turn":2,"name":"order_lookup","arguments":"{ \"id\": 9007199254740993 }","result":"{\"state\":\"pending\"}"}],
		 "answer":"Pending"},
		{"id":"d","prompt":"Open a review","followups":["Collect status","Give JSON","Summarize"],
		 "turn_checks":[{"turn":1,"answer":"opened","grader":"contains"},
		                {"turn":3,"answer":"{\"state\":\"pending\"}","grader":"json_equal"}],
		 "answer":"Review pending"},
		{"id":"e","prompt":"Check a shipment","followups":["Confirm"],
		 "tool_calls":[{"turn":1,"name":"order_lookup","arguments":"{\"id\":42}","result":"{\"state\":\"ready\"}"}],
		 "turn_checks":[{"turn":1,"answer":"Ready","grader":"exact"}],"answer":"Ready to ship"},
		{"id":"f","prompt":"Explain the policy","expect_no_tool_calls":true,"answer":"Seven days"}
	]`
	const publish = `{"operation_id":"` + op + `","expected_version":0,"cases":` + fixture + `}`
	pin := `{"suite_version":1,"suite_sha256":"` + strings.Repeat("a", 64) + `"}`
	const report = `{"status":"COMPLETED","cases":[
		{"id":"a","tool_calls_expected":2,"tool_calls_observed":3,"tool_calls_matched":1,"error_code":"tool_calls_mismatch"},
		{"id":"b","tool_calls_expected":1,"error_code":"tool_and_answer_mismatch"},
		{"id":"c","error_code":"tool_configuration_invalid"},
		{"id":"d","output":"Review pending","checked_turns":[1,3],"failed_turns":[3],"error_code":"turn_checks_mismatch"},
		{"id":"e","tool_calls_expected":1,"tool_calls_observed":1,"tool_calls_matched":1,"checked_turns":[1]},
		{"id":"f","status":"PASSED","tool_calls_expected":0,"continuation_mode":"checkpoint","replayed_batches":0}
	],"extra_metric":42}`
	// A campaign can include older, unclassified votes. Do not recompute the
	// total, invent a sixth category or add a map where the gateway omitted it.
	const campaigns = `[
		{"agent_id":"reviewer","campaign_id":"fe5a52ac-cde7-4f47-8781-83b09cbe69ff",
		 "business_feedback_count":8,"business_feedback_reasons":{
			"incorrect_answer":1,"wrong_tool":2,"missed_context":1,"incomplete_task":1,"slow_response":1}},
		{"agent_id":"reviewer","campaign_id":"dcab91be-53c1-4d7b-99ad-76a1a9e90161","business_feedback_count":2}
	]`

	for _, tc := range []struct {
		method, path, body string
		status             int
		reply              string
		header, value      string
	}{
		{"POST", suites, publish, 201, `{"version":1}`, "", ""},
		{"GET", suites + "/1", "", 200, `{"version":1,"cases":` + fixture + `}`, "", ""},
		{"GET", job, "", 200, report, "", ""},
		{"GET", agent + "/evolution/campaigns", "", 200, campaigns, "", ""},
		{"POST", agent + "/evolution/trigger", pin, 202, `{"status":"QUEUED"}`, "Idempotency-Key", op},
		{"POST", apps + "/rotate", `{"api_key_sha256":"` + strings.Repeat("d", 64) + `"}`, 200, `{"revision":3}`, "If-Match", `"2"`},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				if err != nil || r.Method != tc.method || r.URL.Path != "/v1/agent-api"+tc.path ||
					r.Header.Get("Authorization") != "Bearer creator" || string(raw) != tc.body {
					t.Error("unexpected upstream request")
				}
				if tc.header != "" && r.Header.Get(tc.header) != tc.value {
					t.Errorf("lost %s precondition", tc.header)
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.reply)
			}))
			defer gw.Close()
			bff, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer bff.Close()
			before := bff.store.local.Stats()
			request := func(body, auth string) *httptest.ResponseRecorder {
				r := httptest.NewRequest(tc.method, "/bff/v1"+tc.path, strings.NewReader(body))
				if auth != "" {
					r.Header.Set("Authorization", auth)
				}
				if tc.header != "" {
					r.Header.Set(tc.header, tc.value)
				}
				if body != "" {
					r.Header.Set("Content-Type", "application/json")
				}
				rec := httptest.NewRecorder()
				bff.ServeHTTP(rec, r)
				return rec
			}
			if code := request(tc.body, "").Code; code != 401 {
				t.Fatalf("anonymous status %d", code)
			}
			if tc.path == suites && tc.method == "POST" && request(strings.Repeat(" ", 1<<20)+tc.body, "Bearer creator").Code != 413 {
				t.Fatal("oversized suite accepted")
			}
			rec := request(tc.body, "Bearer creator")
			after := bff.store.local.Stats()
			if after.TxStats.GetWrite() != before.TxStats.GetWrite() {
				t.Fatal("creator traffic wrote to Lumi's journal")
			}
			if rec.Code != tc.status || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("unexpected response status %d or caching policy", rec.Code)
			}
			if rec.Body.String() != tc.reply {
				t.Fatal("creator response changed")
			}
		})
	}
}
