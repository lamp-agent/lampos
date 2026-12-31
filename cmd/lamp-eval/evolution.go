package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/lamp-agent/lampos/api"
)

func evolutionCommand(ctx context.Context, args []string, out, log io.Writer) error {
	const usage = "lamp-eval evolution list|history|trigger|approve|reject|rollback|get-policy|set-policy --agent-id ID [--campaign-id UUID] [--operation-id UUID] [--file JSON] [--gateway ORIGIN] [--days 30] [--as-of RFC3339]"
	if len(args) == 0 {
		return errors.New(usage)
	}
	action := args[0]
	if action == "history" {
		return evolutionHistory(ctx, args[1:], out, log)
	}
	if action == "--help" || action == "-h" {
		_, err := fmt.Fprintln(out, usage)
		return err
	}
	f := flags("evolution "+action, log)
	origin := f.String("gateway", "http://127.0.0.1:8080", "gateway origin authenticated with LAMP_EVAL_TOKEN")
	agent := f.String("agent-id", "", "Agent administered by the authenticated owner")
	id := f.String("campaign-id", "", "campaign UUID for a human decision")
	op := f.String("operation-id", "", "idempotency UUID for a trigger or retry")
	file := f.String("file", "", "policy JSON file for set-policy")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 || !api.ValidAgentID(*agent) {
		return errors.New(usage)
	}
	isDecision := action == "approve" || action == "reject" || action == "rollback"
	if isDecision != (*id != "") || (*id != "" && !validID(*id)) || (*op != "" && (action != "trigger" || !validID(*op))) || (action == "set-policy") != (*file != "") {
		return errors.New(usage)
	}
	path := "/v1/agent-api/agents/" + *agent + "/evolution/"
	method := http.MethodGet
	var body io.Reader
	switch action {
	case "list":
		path += "campaigns"
	case "get-policy":
		path += "policy"
	case "set-policy":
		path += "policy"
		method = http.MethodPut
		p, err := os.Open(*file)
		if err != nil {
			return err
		}
		defer p.Close()
		data, err := readBounded(p, 16<<10)
		if err != nil {
			return err
		}
		if !json.Valid(data) {
			return errors.New("invalid policy JSON")
		}
		body = bytes.NewReader(data)
	case "trigger":
		path += "trigger"
		method = http.MethodPost
		if *op == "" {
			var b [16]byte
			if _, err := rand.Read(b[:]); err != nil {
				return err
			}
			b[6] = b[6]&15 | 64
			b[8] = b[8]&63 | 128
			*op = fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
		}
		fmt.Fprintln(log, "Trigger operation", *op)
	case "approve", "reject", "rollback":
		path += *id + "/" + action
		method = http.MethodPost
	default:
		return errors.New(usage)
	}
	c, err := gatewayClient(*origin)
	if err != nil {
		return err
	}
	defer c.client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, method, c.origin+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if action == "trigger" {
		req.Header.Set("Idempotency-Key", *op)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && !(action == "trigger" && resp.StatusCode == http.StatusAccepted) {
		return fmt.Errorf("evolution %s: gateway returned HTTP %d", action, resp.StatusCode)
	}
	raw, err := readBounded(resp.Body, 16<<20)
	if err != nil {
		return err
	}
	if !json.Valid(raw) {
		return errors.New("invalid evolution response")
	}
	_, err = fmt.Fprintln(out, string(bytes.TrimSpace(raw)))
	return err
}
