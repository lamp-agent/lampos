package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type channelBinding struct {
	config  channels.Config
	adapter channels.Adapter
}

type channelService struct {
	bindings map[string]channelBinding
	signing  map[string][]byte
	state    channelState
	client   *http.Client
	now      func() time.Time
}

var channelProviders = []string{"telegram", "slack", "discord", "feishu", "whatsapp", "email"}

func (s *service) initChannels(getenv func(string) string) error {
	if !s.roles.Gateway || len(s.config.Channels) == 0 {
		return nil
	}
	adapters, err := channels.NewRegistry(s.config.Channels, getenv)
	if err != nil {
		return err
	}
	c := &channelService{
		bindings: make(map[string]channelBinding, len(adapters)), signing: map[string][]byte{},
		state: channelState{redis: s.cache}, now: time.Now,
		client: &http.Client{Timeout: 4 * time.Second},
	}
	if s.config.Storage.Driver == "postgres" && s.cache == nil {
		return errors.New("channels require Valkey for split delivery receipts")
	}
	apps := make(map[string]TenantAppConfig, len(s.config.TenantApps))
	signingApps := make(map[[32]byte]string)
	for _, app := range s.config.TenantApps {
		apps[app.ID] = app
	}
	for _, binding := range s.config.Channels {
		app, found := apps[binding.AppID]
		secretEnv := binding.ReplySigningSecretEnv
		if found {
			if app.WebhookURL == "" || !slices.Contains(app.Allowed, binding.AgentID) || secretEnv != "" && secretEnv != app.SigningEnv {
				return errors.New("channel requires an allowed Agent and a signed tenant application webhook")
			}
			secretEnv = app.SigningEnv
		}
		secret := []byte(getenv(secretEnv))
		if secretEnv == "" || len(secret) < 32 || len(secret) > 1024 || string(secret) == getenv(binding.SecretEnv) || string(secret) == getenv(binding.BotTokenEnv) || string(secret) == getenv(binding.AppSecretEnv) {
			return errors.New("channel requires a distinct tenant application reply signing secret")
		}
		if previous := c.signing[binding.AppID]; previous != nil && !hmac.Equal(previous, secret) {
			return errors.New("channel reply signing secrets differ for the same application")
		}
		digest := sha256.Sum256(secret)
		if previous := signingApps[digest]; previous != "" && previous != binding.AppID {
			return errors.New("channel applications share a reply signing secret")
		}
		signingApps[digest] = binding.AppID
		c.signing[binding.AppID] = secret
		c.bindings[binding.ID] = channelBinding{config: binding, adapter: adapters[binding.ID]}
		if binding.Provider == "discord" && s.cache != nil && c.state.keys == nil {
			c.state.keys, err = envelope.FromEnvironment()
			if err != nil {
				return errors.New("discord channel requires LAMP_ENVELOPE_KEYS for shared follow-up credentials")
			}
		}
	}
	s.channels = c
	return nil
}

func (s *service) mountChannels(mux *http.ServeMux) {
	if s.channels == nil {
		return
	}
	for _, provider := range channelProviders {
		mux.HandleFunc("POST /v1/channels/"+provider+"/{channel_id}/"+channels.ValidPath(provider), func(w http.ResponseWriter, r *http.Request) {
			s.ingestChannel(w, r, provider)
		})
	}
	mux.HandleFunc("GET /v1/channels/whatsapp/{channel_id}/webhook", s.verifyWhatsAppChallenge)
	mux.HandleFunc("POST /v1/channels/replies/{app_id}", s.deliverChannelReply)
}

func (s *service) verifyWhatsAppChallenge(w http.ResponseWriter, r *http.Request) {
	b := s.channels.bindings[r.PathValue("channel_id")]
	verifier, ok := b.adapter.(interface {
		VerifyChallenge(url.Values) (string, error)
	})
	if b.config.Provider != "whatsapp" || !ok {
		http.NotFound(w, r)
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		callProblem(w, http.StatusBadRequest, "invalid_channel_challenge")
		return
	}
	challenge, err := verifier.VerifyChallenge(query)
	if errors.Is(err, channels.ErrUnauthorized) {
		callProblem(w, http.StatusUnauthorized, "invalid_channel_verification")
		return
	}
	if err != nil {
		callProblem(w, http.StatusBadRequest, "invalid_channel_challenge")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.WriteString(w, challenge)
}

func (s *service) mountChannelCatalog(mux *http.ServeMux) {
	if s.roles.Gateway {
		mux.HandleFunc("GET "+agentAPIPrefix+"/channels", s.authenticated(s.listChannelCatalog))
	}
}

func (s *service) listChannelCatalog(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	type channel struct {
		ID          string `json:"id"`
		Provider    string `json:"provider"`
		AgentID     string `json:"agent_id"`
		BotName     string `json:"bot_name"`
		WebhookPath string `json:"webhook_path"`
	}
	type provider struct {
		Provider   string `json:"provider"`
		Configured bool   `json:"configured"`
	}
	bindings := []channel{}
	configured := map[string]bool{}
	if s.channels != nil {
		principal, app := appCaller(r.Context())
		for _, binding := range s.channels.bindings {
			c := binding.config
			if !app || owner.TenantID != "app."+c.AppID || principal.Policy.ID != c.AppID || !slices.Contains(principal.Policy.Allowed, c.AgentID) {
				continue
			}
			configured[c.Provider] = true
			bindings = append(bindings, channel{
				ID: c.ID, Provider: c.Provider, AgentID: c.AgentID, BotName: c.BotName,
				WebhookPath: "/v1/channels/" + c.Provider + "/" + c.ID + "/" + channels.ValidPath(c.Provider),
			})
		}
		slices.SortFunc(bindings, func(a, b channel) int { return strings.Compare(a.ID, b.ID) })
	}
	catalog := make([]provider, 0, len(channelProviders))
	for _, name := range channelProviders {
		catalog = append(catalog, provider{Provider: name, Configured: configured[name]})
	}
	writeJSON(w, http.StatusOK, struct {
		Channels []channel  `json:"channels"`
		Catalog  []provider `json:"catalog"`
	}{Channels: bindings, Catalog: catalog})
}

func channelDigest(values ...string) string {
	return sha256Hex(envelope.Context(values...))
}

func sha256Hex(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func (b channelBinding) owner(room string) api.Scope {
	return api.Scope{TenantID: "app." + b.config.AppID, UserID: "im-" + channelDigest(b.config.Provider, b.config.ID, room)}
}

func (s *service) ingestChannel(w http.ResponseWriter, r *http.Request, provider string) {
	c := s.channels
	binding, found := c.bindings[r.PathValue("channel_id")]
	if !found || binding.config.Provider != provider {
		http.NotFound(w, r)
		return
	}
	const bodyLimit = 256 << 10
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, bodyLimit))
	if err != nil {
		rejectJSONBody(w, err)
		return
	}
	incoming, err := binding.adapter.Decode(r.Header, body, c.now())
	if errors.Is(err, channels.ErrUnauthorized) {
		callProblem(w, http.StatusUnauthorized, "invalid_channel_signature")
		return
	}
	if err != nil {
		callProblem(w, http.StatusBadRequest, "invalid_channel_message")
		return
	}
	if provider == "discord" || provider == "slack" {
		// Both providers require acknowledgement within three seconds.
		ctx, cancel := context.WithTimeout(r.Context(), 2500*time.Millisecond)
		defer cancel()
		r = r.WithContext(ctx)
	}
	if action := incoming.Approval; action != nil {
		owner := binding.owner(action.Room)
		if !s.admit(w, r, owner) {
			return
		}
		if err := s.decideChannelApproval(r.Context(), binding, owner, *action); err != nil {
			workbenchError(w, err)
			return
		}
	} else if m := incoming.Message; m != nil {
		if !s.submitChannelMessage(w, r, binding, *m) {
			return
		}
	} else {
		for _, m := range incoming.Messages {
			if !s.submitChannelMessage(w, r, binding, m) {
				return
			}
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	switch {
	case incoming.Response != nil:
		writeJSON(w, http.StatusOK, incoming.Response)
	case incoming.PlainText != "":
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, incoming.PlainText)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func (s *service) decideChannelApproval(ctx context.Context, b channelBinding, owner api.Scope, a channels.ApprovalAction) error {
	if a.ChannelID != b.config.ID || !validCallID(a.RunID) || !validCallID(a.InteractionID) ||
		!api.ValidExternalID(a.ActorID) || !api.ValidExternalID(a.Room) || !api.ValidExternalID(a.MessageID) ||
		a.Thread != "" && !api.ValidExternalID(a.Thread) || a.Decision != store.Approve && a.Decision != store.Reject {
		return api.ErrInvalid
	}
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	policy, err := s.lookupApp(ctx, appLookup{ID: b.config.AppID})
	if err != nil {
		return err
	}
	if !slices.Contains(policy.Allowed, b.config.AgentID) {
		return api.ErrForbidden
	}
	principal := appPrincipal{Policy: policy, Owner: owner, AgentID: b.config.AgentID, Actor: a.ActorID, ActorType: "HUMAN"}
	ctx = context.WithValue(ctx, appContextKey{}, principal)
	// GetRun applies the owner predicate inside Runtime, including in split deployments.
	result, err := s.workbench(ctx, workbenchRequest{Action: "run", Owner: owner, ID: a.RunID})
	if err != nil {
		return err
	}
	run := result.Run
	if run == nil || run.ID != a.RunID {
		return store.ErrNotFound
	}
	result, err = s.workbench(ctx, workbenchRequest{Action: "interactive.room", Owner: owner, ID: run.SessionID})
	if err != nil {
		return err
	}
	room := result.Session
	if room == nil || room.AppID != b.config.AppID || room.AgentID != b.config.AgentID || room.Status != "ACTIVE" ||
		run.SessionID != store.ExternalSessionID(room.AppID, room.AgentID, room.ExternalSessionKey) {
		return api.ErrForbidden
	}
	// Slack may place a top-level request's reply in a newly created thread.
	// Authorize the recorded delivery target for this run's triggering message.
	target, found, err := s.channels.state.target(ctx, owner, room.ExternalSessionKey, run.TriggerExternalMessageID, s.channels.now(), false)
	if err != nil {
		return err
	}
	if !found || target.Room != a.Room || target.Thread != a.Thread {
		return api.ErrForbidden
	}
	i := run.Interaction
	if run.Status != store.RunWaitingApproval || i == nil || i.Kind != store.InteractionHITL ||
		i.InteractionID != a.InteractionID || !slices.Contains(i.AllowedDecisions, a.Decision) {
		return api.ErrConflict
	}
	// DecideInteraction rechecks the initiating actor, interaction and call under
	// the durable run fence. Two callbacks cannot decide two successive prompts.
	_, err = s.workbench(ctx, workbenchRequest{Action: "interactive.hitl", Owner: owner, ID: a.RunID,
		Decision: store.InteractionDecision{InteractionID: a.InteractionID, CallID: i.CallID, Decision: a.Decision}})
	return err
}

func (s *service) submitChannelMessage(w http.ResponseWriter, r *http.Request, b channelBinding, m channels.Message) bool {
	if !api.ValidExternalID(m.ID) || !api.ValidExternalID(m.Room) || m.Target.Room != m.Room ||
		m.Thread != "" && !api.ValidExternalID(m.Thread) || m.Target.Thread != "" && !api.ValidExternalID(m.Target.Thread) {
		fail(w, api.ErrInvalid)
		return false
	}
	owner := b.owner(m.Room)
	if !s.admit(w, r, owner) {
		return false
	}
	policy, err := s.lookupApp(r.Context(), appLookup{ID: b.config.AppID})
	if err != nil {
		workbenchError(w, err)
		return false
	}
	if !slices.Contains(policy.Allowed, b.config.AgentID) {
		fail(w, api.ErrForbidden)
		return false
	}
	actor := api.Participant{ActorType: "HUMAN", ActorID: m.ActorID, DisplayName: m.DisplayName}
	if actor.Validate() != nil {
		actor.DisplayName = actor.ActorID
		if actor.Validate() != nil {
			fail(w, api.ErrInvalid)
			return false
		}
	}
	mode, topology := store.IngestOnly, "GROUP"
	if m.Trigger {
		mode = store.TriggerRun
	}
	if m.Direct {
		topology = "DIRECT"
	}
	ctx := r.Context()
	if b.config.Provider == "email" {
		m.Thread, err = s.channels.state.emailThread(ctx, owner, m, s.channels.now())
		if err != nil {
			callProblem(w, http.StatusServiceUnavailable, "channel_delivery_unavailable")
			return false
		}
		m.Target.Thread = m.Thread
	}
	key := "im." + b.config.ID + "." + owner.UserID + "." + channelDigest(m.Thread)
	messageID := "im-" + channelDigest(m.ID)
	if m.Trigger {
		now := s.channels.now()
		ttl := channelReplyTTL
		if m.Target.Credential != "" {
			seconds, _ := strconv.ParseInt(r.Header.Get("X-Signature-Timestamp"), 10, 64)
			ttl = min(14*time.Minute, time.Unix(seconds, 0).Add(14*time.Minute).Sub(now))
		}
		if err := s.channels.state.recordTarget(ctx, owner, key, messageID, m.Target, now, ttl); err != nil {
			callProblem(w, http.StatusServiceUnavailable, "channel_delivery_unavailable")
			return false
		}
	}
	principal := appPrincipal{Policy: policy, Owner: owner, Actor: actor.ActorID, ActorType: actor.ActorType, AgentID: b.config.AgentID}
	ctx = context.WithValue(ctx, appContextKey{}, principal)
	res, err := s.workbench(ctx, workbenchRequest{
		Action: "interactive.submit", Owner: owner, AgentID: b.config.AgentID, OperationID: messageID, Input: turnInput{Text: m.Text},
		External: &store.ExternalMessage{
			AppID: b.config.AppID, AgentID: b.config.AgentID, Owner: owner, ExternalSessionKey: key, ExternalMessageID: messageID,
			Participant: actor, Topology: topology, DeliveryMode: mode, UpsertSession: true,
		},
	})
	if err != nil {
		workbenchError(w, err)
		return false
	}
	if res.Receipt == nil {
		callProblem(w, http.StatusBadGateway, "runtime_unavailable")
		return false
	}
	if m.Trigger && b.config.ProactiveNotifications {
		if err := s.channels.state.rememberRoom(ctx, owner, key, m.Room, m.Thread, s.channels.now()); err != nil {
			callProblem(w, http.StatusServiceUnavailable, "channel_delivery_unavailable")
			return false
		}
	}
	return true
}

func validDigestID(value string) bool {
	_, err := hex.DecodeString(value)
	return len(value) == sha256.Size*2 && err == nil
}

func (s *service) deliverChannelReply(w http.ResponseWriter, r *http.Request) {
	c := s.channels
	app := r.PathValue("app_id")
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
	if err != nil {
		rejectJSONBody(w, err)
		return
	}
	if !channels.VerifySignature(r.Header, "X-Lamp-Signature-256", string(c.signing[app]), body) {
		callProblem(w, http.StatusUnauthorized, "invalid_reply_signature")
		return
	}
	var event wire.Event
	if err := json.Unmarshal(body, &event); err != nil || event.AppID != app || !validCallID(event.ID) ||
		len(r.Header.Values("X-Lamp-Event-ID")) != 1 || event.ID != r.Header.Get("X-Lamp-Event-ID") {
		callProblem(w, http.StatusBadRequest, "invalid_channel_reply")
		return
	}
	parts := strings.Split(event.ExternalSessionKey, ".")
	approval := event.Type == "interaction.hitl_required"
	proactive := event.Type == "proactive.message"
	// Non-channel callbacks (including delegated runs) share this endpoint.
	// An undeliverable proactive notification, however, must remain visible
	// to the Outbox rather than being acknowledged as delivered.
	unroutable := func(status int) {
		if proactive {
			callProblem(w, status, "proactive_notification_unavailable")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
	if len(parts) != 4 || parts[0] != "im" || (!approval && !proactive && event.Type != "run.completed") {
		unroutable(http.StatusBadRequest)
		return
	}
	b, ok := c.bindings[parts[1]]
	ownerDigest, ownerOK := strings.CutPrefix(parts[2], "im-")
	messageDigest, messageOK := strings.CutPrefix(event.TriggerExternalMessageID, "im-")
	if proactive && (!b.config.ProactiveNotifications || event.TriggerExternalMessageID != "" || !validCallID(event.RunID)) {
		unroutable(http.StatusForbidden)
		return
	}
	if !ok || b.config.AppID != app || b.config.AgentID != event.AgentID || !ownerOK || !validDigestID(ownerDigest) ||
		!validDigestID(parts[3]) || (!proactive && (!messageOK || !validDigestID(messageDigest))) ||
		event.SessionID != store.ExternalSessionID(app, b.config.AgentID, event.ExternalSessionKey) {
		unroutable(http.StatusForbidden)
		return
	}
	var payload struct {
		Text          string `json:"text"`
		InteractionID string `json:"interaction_id"`
	}
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		callProblem(w, http.StatusBadRequest, "invalid_channel_reply")
		return
	}
	if !approval && strings.TrimSpace(payload.Text) == "" {
		unroutable(http.StatusBadRequest)
		return
	}
	owner := api.Scope{TenantID: "app." + app, UserID: parts[2]}
	if _, err := traffic.ForRequest(r.Context(), owner.TenantID, owner.UserID); err != nil {
		fail(w, err)
		return
	}
	if !s.allowActiveOwner(w, r, owner) {
		return
	}
	if err := defcon.CheckWrite(); err != nil {
		fail(w, err)
		return
	}
	policy, err := s.lookupApp(r.Context(), appLookup{ID: app})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if !slices.Contains(policy.Allowed, b.config.AgentID) {
		unroutable(http.StatusForbidden)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	target, present, err := c.state.target(ctx, owner, event.ExternalSessionKey, event.TriggerExternalMessageID, c.now(), b.config.Provider == "discord")
	if err != nil {
		callProblem(w, http.StatusServiceUnavailable, "channel_delivery_unavailable")
		return
	}
	if !present || b.owner(target.Room) != owner || proactive && channelDigest(target.Thread) != parts[3] {
		unroutable(http.StatusGone)
		return
	}
	if proactive {
		result, err := s.workbench(ctx, workbenchRequest{Action: "run", Owner: owner, ID: event.RunID})
		if err != nil {
			workbenchError(w, err)
			return
		}
		run := result.Run
		if run == nil || run.ID != event.RunID || run.SessionID != event.SessionID || !run.IsProactive() ||
			run.Status != store.RunCompleted || run.TriggerExternalMessageID != "" {
			unroutable(http.StatusForbidden)
			return
		}
		// Unattended work never forwards external input or generated content.
		payload.Text = "A scheduled update is ready in LampOS."
	}
	var sender channels.ApprovalSender
	var prompt channels.ApprovalPrompt
	if approval {
		sender, ok = channels.ApprovalDelivery(b.adapter)
		if !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !validCallID(event.RunID) || !validCallID(payload.InteractionID) {
			callProblem(w, http.StatusBadRequest, "invalid_channel_reply")
			return
		}
		result, err := s.workbench(ctx, workbenchRequest{Action: "run", Owner: owner, ID: event.RunID})
		if err != nil {
			workbenchError(w, err)
			return
		}
		run := result.Run
		if run == nil || run.SessionID != event.SessionID || run.TriggerExternalMessageID != event.TriggerExternalMessageID ||
			run.Status != store.RunWaitingApproval || run.Interaction == nil || run.Interaction.Kind != store.InteractionHITL ||
			run.Interaction.InteractionID != payload.InteractionID {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		i := run.Interaction
		prompt = channels.ApprovalPrompt{RunID: run.ID, InteractionID: i.InteractionID, Text: "Approval requested for " + i.ToolName,
			AllowApprove: slices.Contains(i.AllowedDecisions, store.Approve), AllowReject: slices.Contains(i.AllowedDecisions, store.Reject)}
		if _, warning := api.InteractionWarning(i.Kind, i.InteractionID, i.CallID, i.RiskReason); warning != "" {
			prompt.Text += "\n" + warning
		}
		if !prompt.AllowApprove && !prompt.AllowReject {
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	if err := c.state.deliver(ctx, owner, event.ID, c.now, func() error {
		if err := defcon.CheckWrite(); err != nil {
			return err
		}
		if approval {
			return sender.SendApproval(ctx, c.client, target, event.ID, prompt)
		}
		parts := channels.WithReplyParts(ctx, func(part int, send func() error) error {
			if err := defcon.CheckWrite(); err != nil {
				return err
			}
			return c.state.deliverPart(ctx, owner, event.ID, part, c.now, send)
		})
		return b.adapter.Reply(parts, c.client, target, event.ID, payload.Text)
	}); err != nil {
		callProblem(w, http.StatusBadGateway, "channel_delivery_unavailable")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
