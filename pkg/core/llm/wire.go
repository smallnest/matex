package llm

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

type adapter interface {
	path(req Request) string
	headers(c *Client) http.Header
	build(req Request) ([]byte, error)
	parseRequest(body []byte) (*Request, error)
	parse(body []byte) (*Response, error)
	newStepper(s *sse) func() ([]Event, bool, error)
}

var adapters = map[Protocol]adapter{
	ProtocolChat:      chatAdapter{},
	ProtocolResponses: responsesAdapter{},
	ProtocolAnthropic: anthropicAdapter{},
	ProtocolGemini:    geminiAdapter{},
}

// Convert translates a wire request body from one protocol to another through Request.
func Convert(body []byte, from, to Protocol) ([]byte, error) {
	af, ok := adapters[from]
	if !ok {
		return nil, errs.Invalid(0, "llm: unsupported protocol %q", from)
	}
	at, ok := adapters[to]
	if !ok {
		return nil, errs.Invalid(0, "llm: unsupported protocol %q", to)
	}
	r, err := af.parseRequest(body)
	if err != nil {
		return nil, errs.InternalWrap(0, err, "llm: parse %s request", from)
	}
	out, err := at.build(*r)
	if err != nil {
		return nil, errs.InternalWrap(0, err, "llm: build %s request", to)
	}
	return out, nil
}

// ---- shared helpers ---------------------------------------------------------

type toolBuf struct {
	id, name     string
	initialInput jsonx.Value
	args         strings.Builder
}

func (t *toolBuf) finalizedArgs(defaultEmpty string) string {
	if t.args.Len() > 0 {
		return t.args.String()
	}
	if len(t.initialInput) > 0 && string(bytes.TrimSpace(t.initialInput)) != "{}" {
		return compactJSON(t.initialInput)
	}
	return defaultEmpty
}

func zeroUsage(u Usage) bool { return u.InputTokens == 0 && u.OutputTokens == 0 && u.TotalTokens == 0 }

func nextSSEChunk[T any](s *sse, proto string, done []byte) (T, bool, error) {
	var v T
	data, ok, err := s.next()
	if err != nil {
		return v, false, fmt.Errorf("llm: %s stream: %w", proto, err)
	}
	if !ok || (done != nil && bytes.Equal(data, done)) {
		return v, false, nil
	}
	if err := jsonx.Unmarshal(data, &v); err != nil {
		return v, false, fmt.Errorf("llm: %s event: %w", proto, err)
	}
	return v, true, nil
}

func finalizeStream(order []int, pending map[int]*toolBuf, defaultEmpty string, usage Usage, stop string) ([]Event, bool, error) {
	evs := make([]Event, 0, len(order)+2)
	for _, i := range order {
		b := pending[i]
		evs = append(evs, Event{Kind: EventToolCall, ToolCall: ToolCall{ID: b.id, Name: b.name, Arguments: b.finalizedArgs(defaultEmpty)}})
	}
	if !zeroUsage(usage) {
		evs = append(evs, Event{Kind: EventUsage, Usage: usage})
	}
	return append(evs, Event{Kind: EventDone, Stop: stop}), false, nil
}

func mapFinish(s string, table map[string]string) string {
	if s == "" {
		return ""
	}
	if mapped, ok := table[s]; ok {
		return mapped
	}
	return "other"
}

func jsonString(s string) jsonx.Value { b, _ := jsonx.Marshal(s); return b }

func compactJSON(raw jsonx.Value) string {
	if len(raw) == 0 || !jsonx.Valid(raw) {
		return "{}"
	}
	if v, err := jsonx.Compact(raw); err == nil {
		return string(v)
	}
	return "{}"
}

func rawObject(s string) jsonx.Value {
	s = strings.TrimSpace(s)
	if s == "" {
		return jsonx.Value("{}")
	}
	if raw := jsonx.Value(s); jsonx.Valid(raw) {
		return raw
	}
	b, _ := jsonx.Marshal(map[string]string{"input": s})
	return b
}

func schemaValue(s any) (jsonx.Value, error) {
	if s == nil {
		return nil, nil
	}
	return jsonx.Marshal(s)
}

func schemaObject(raw jsonx.Value) any {
	if len(raw) == 0 {
		return nil
	}
	var v any
	if err := jsonx.Unmarshal(raw, &v); err != nil {
		return nil
	}
	return v
}

func argsString(raw jsonx.Value) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := jsonx.Unmarshal(raw, &s); err == nil {
		return s
	}
	return compactJSON(raw)
}

func contentText(raw jsonx.Value) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := jsonx.Unmarshal(raw, &s); err == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := jsonx.Unmarshal(raw, &parts); err == nil {
		var b strings.Builder
		for _, p := range parts {
			if p.Type == "text" {
				b.WriteString(p.Text)
			}
		}
		return b.String()
	}
	return ""
}

func responseOutput(raw jsonx.Value) string {
	if len(raw) == 0 {
		return ""
	}
	var obj struct {
		Output string `json:"output"`
	}
	if err := jsonx.Unmarshal(raw, &obj); err == nil && obj.Output != "" {
		return obj.Output
	}
	return compactJSON(raw)
}

func toolChoiceFromWire(raw jsonx.Value) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := jsonx.Unmarshal(raw, &s); err == nil {
		if s == "any" {
			return "required"
		}
		return s
	}
	var obj struct {
		Type     string `json:"type"`
		Name     string `json:"name"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := jsonx.Unmarshal(raw, &obj); err == nil {
		if obj.Function.Name != "" {
			return "name:" + obj.Function.Name
		}
		if obj.Name != "" {
			return "name:" + obj.Name
		}
		switch obj.Type {
		case "any":
			return "required"
		case "auto", "none":
			return obj.Type
		}
	}
	return ""
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v != "" {
			return v
		}
	}
	return ""
}

func bearerHeaders(apiKey string) http.Header {
	h := http.Header{}
	if apiKey != "" {
		h.Set("Authorization", "Bearer "+apiKey)
	}
	return h
}

// ---- OpenAI Chat Completions ------------------------------------------------

type chatAdapter struct{}

func (chatAdapter) path(Request) string                  { return "/chat/completions" }
func (chatAdapter) headers(c *Client) http.Header        { return bearerHeaders(c.apiKey) }
func (chatAdapter) build(req Request) ([]byte, error)    { return req.ToChat() }
func (chatAdapter) parse(body []byte) (*Response, error) { return ParseChat(body) }

type chatToolDef struct {
	Type     string `json:"type"`
	Function struct {
		Name        string      `json:"name"`
		Description string      `json:"description,omitempty"`
		Parameters  jsonx.Value `json:"parameters,omitempty"`
	} `json:"function"`
}

type chatToolCallWire struct {
	Index    int    `json:"index,omitempty"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments,omitempty"`
	} `json:"function"`
}

type chatWireMsg struct {
	Role       string             `json:"role"`
	Content    jsonx.Value        `json:"content"`
	ToolCallID string             `json:"tool_call_id,omitempty"`
	ToolCalls  []chatToolCallWire `json:"tool_calls,omitempty"`
}

type chatStreamOpts struct {
	IncludeUsage bool `json:"include_usage"`
}

type chatWireReq struct {
	Model         string          `json:"model"`
	Messages      []chatWireMsg   `json:"messages"`
	MaxTokens     int             `json:"max_tokens,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	TopP          *float64        `json:"top_p,omitempty"`
	Stop          []string        `json:"stop,omitempty"`
	Tools         []chatToolDef   `json:"tools,omitempty"`
	ToolChoice    jsonx.Value     `json:"tool_choice,omitempty"`
	Stream        bool            `json:"stream,omitempty"`
	StreamOptions *chatStreamOpts `json:"stream_options,omitempty"`
}

type chatUsageWire struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

func (r Request) ToChat() ([]byte, error) {
	msgs := make([]chatWireMsg, 0, len(r.Messages)+1)
	if r.System != "" {
		msgs = append(msgs, chatWireMsg{Role: "system", Content: jsonString(r.System)})
	}
	for _, m := range r.Messages {
		wm := chatWireMsg{Role: m.Role, Content: jsonString(m.Content)}
		if m.Role == "system" || m.Role == "tool" {
			wm.ToolCallID = m.ToolCallID
		} else if len(m.ToolCalls) > 0 {
			wm.ToolCalls = make([]chatToolCallWire, len(m.ToolCalls))
			for i, tc := range m.ToolCalls {
				wm.ToolCalls[i] = chatToolCallWire{ID: tc.ID, Type: "function"}
				wm.ToolCalls[i].Function.Name = tc.Name
				wm.ToolCalls[i].Function.Arguments = tc.Arguments
			}
		}
		msgs = append(msgs, wm)
	}
	w := chatWireReq{Model: r.Model, Messages: msgs, MaxTokens: r.MaxTokens, Temperature: r.Temperature, TopP: r.TopP, Stop: r.Stop}
	if len(r.Tools) > 0 {
		w.Tools = make([]chatToolDef, len(r.Tools))
		for i, t := range r.Tools {
			params, err := schemaValue(t.Schema)
			if err != nil {
				return nil, err
			}
			w.Tools[i].Type = "function"
			w.Tools[i].Function.Name = t.Name
			w.Tools[i].Function.Description = t.Description
			w.Tools[i].Function.Parameters = params
		}
		if r.ToolChoice != "" {
			if name, ok := strings.CutPrefix(r.ToolChoice, "name:"); ok {
				w.ToolChoice, _ = jsonx.Marshal(map[string]any{"type": "function", "function": map[string]string{"name": name}})
			} else {
				w.ToolChoice = jsonString(r.ToolChoice)
			}
		}
	}
	if r.Stream {
		w.Stream = true
		w.StreamOptions = &chatStreamOpts{IncludeUsage: true}
	}
	return jsonx.Marshal(w)
}

func (chatAdapter) parseRequest(b []byte) (*Request, error) {
	var wire chatWireReq
	if err := jsonx.Unmarshal(b, &wire); err != nil {
		return nil, err
	}
	r := &Request{Model: wire.Model, MaxTokens: wire.MaxTokens, Temperature: wire.Temperature, TopP: wire.TopP, Stop: wire.Stop}
	var sys []string
	for _, m := range wire.Messages {
		text := contentText(m.Content)
		if m.Role == "system" {
			sys = append(sys, text)
			continue
		}
		msg := Message{Role: m.Role, Content: text, ToolCallID: m.ToolCallID}
		for _, tc := range m.ToolCalls {
			msg.ToolCalls = append(msg.ToolCalls, ToolCall{ID: tc.ID, Name: tc.Function.Name, Arguments: tc.Function.Arguments})
		}
		r.Messages = append(r.Messages, msg)
	}
	if len(sys) > 0 {
		r.System = strings.Join(sys, "\n")
	}
	for _, t := range wire.Tools {
		r.Tools = append(r.Tools, Tool{Name: t.Function.Name, Description: t.Function.Description, Schema: schemaObject(t.Function.Parameters)})
	}
	r.ToolChoice = toolChoiceFromWire(wire.ToolChoice)
	return r, nil
}

func ParseChat(body []byte) (*Response, error) {
	var raw struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content   string             `json:"content"`
				ToolCalls []chatToolCallWire `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *chatUsageWire `json:"usage"`
	}
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	out := &Response{ID: raw.ID, Model: raw.Model}
	if raw.Usage != nil {
		out.Usage = Usage{raw.Usage.PromptTokens, raw.Usage.CompletionTokens, raw.Usage.TotalTokens}
	}
	if len(raw.Choices) > 0 {
		m := raw.Choices[0].Message
		out.Content = m.Content
		out.FinishReason = chatFinish(raw.Choices[0].FinishReason)
		for _, tc := range m.ToolCalls {
			out.ToolCalls = append(out.ToolCalls, ToolCall{ID: tc.ID, Name: tc.Function.Name, Arguments: tc.Function.Arguments})
		}
	}
	return out, nil
}

var chatFinishMap = map[string]string{
	"stop": "stop", "length": "length", "content_filter": "content_filter",
	"tool_calls": "tool_calls", "function_call": "tool_calls",
}

func chatFinish(s string) string { return mapFinish(s, chatFinishMap) }

func (chatAdapter) newStepper(s *sse) func() ([]Event, bool, error) {
	pending := map[int]*toolBuf{}
	var order []int
	var usage Usage
	var stop string
	doneTok := []byte("[DONE]")
	return func() ([]Event, bool, error) {
		for {
			type chunkWire struct {
				Choices []struct {
					Delta struct {
						Content   string             `json:"content"`
						ToolCalls []chatToolCallWire `json:"tool_calls"`
					} `json:"delta"`
					FinishReason string `json:"finish_reason"`
				} `json:"choices"`
				Usage *chatUsageWire `json:"usage"`
			}
			chunk, ok, err := nextSSEChunk[chunkWire](s, "chat", doneTok)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				return finalizeStream(order, pending, "", usage, chatFinish(stop))
			}
			var evs []Event
			if len(chunk.Choices) > 0 {
				d := chunk.Choices[0].Delta
				if d.Content != "" {
					evs = append(evs, Event{Kind: EventText, Text: d.Content})
				}
				for _, tc := range d.ToolCalls {
					b := pending[tc.Index]
					if b == nil {
						b = &toolBuf{}
						pending[tc.Index] = b
						order = append(order, tc.Index)
					}
					if tc.ID != "" {
						b.id = tc.ID
					}
					if tc.Function.Name != "" {
						b.name = tc.Function.Name
					}
					b.args.WriteString(tc.Function.Arguments)
				}
				if chunk.Choices[0].FinishReason != "" {
					stop = chunk.Choices[0].FinishReason
				}
			}
			if chunk.Usage != nil {
				usage = Usage{chunk.Usage.PromptTokens, chunk.Usage.CompletionTokens, chunk.Usage.TotalTokens}
			}
			if len(evs) > 0 {
				return evs, true, nil
			}
		}
	}
}

// ---- OpenAI Responses --------------------------------------------------------

type responsesAdapter struct{}

func (responsesAdapter) path(Request) string                  { return "/responses" }
func (responsesAdapter) headers(c *Client) http.Header        { return bearerHeaders(c.apiKey) }
func (responsesAdapter) build(req Request) ([]byte, error)    { return req.ToResponses() }
func (responsesAdapter) parse(body []byte) (*Response, error) { return ParseResponses(body) }

type respContentWire struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type respItemWire struct {
	Type      string            `json:"type"`
	ID        string            `json:"id,omitempty"`
	Role      string            `json:"role,omitempty"`
	CallID    string            `json:"call_id,omitempty"`
	Name      string            `json:"name,omitempty"`
	Arguments jsonx.Value       `json:"arguments,omitempty"`
	Output    string            `json:"output,omitempty"`
	Content   []respContentWire `json:"content,omitempty"`
}

type respToolWire struct {
	Type        string      `json:"type"`
	Name        string      `json:"name"`
	Description string      `json:"description,omitempty"`
	Parameters  jsonx.Value `json:"parameters,omitempty"`
}

type respReqWire struct {
	Model       string         `json:"model"`
	Input       []respItemWire `json:"input"`
	Store       *bool          `json:"store,omitempty"`
	System      string         `json:"instructions,omitempty"`
	MaxTokens   int            `json:"max_output_tokens,omitempty"`
	Temperature *float64       `json:"temperature,omitempty"`
	TopP        *float64       `json:"top_p,omitempty"`
	Tools       []respToolWire `json:"tools,omitempty"`
	ToolChoice  jsonx.Value    `json:"tool_choice,omitempty"`
	Stream      bool           `json:"stream,omitempty"`
}

type respReplyWire struct {
	ID                string         `json:"id"`
	Model             string         `json:"model"`
	Status            string         `json:"status"`
	Output            []respItemWire `json:"output"`
	IncompleteDetails struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
	Usage struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
		TotalTokens  int `json:"total_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

func (r Request) ToResponses() ([]byte, error) {
	input := make([]respItemWire, 0, len(r.Messages))
	for _, m := range r.Messages {
		switch m.Role {
		case "system":
			input = append(input, respItemWire{Type: "message", Role: "system", Content: []respContentWire{{Type: "input_text", Text: m.Content}}})
		case "tool":
			input = append(input, respItemWire{Type: "function_call_output", CallID: m.ToolCallID, Output: m.Content})
		case "assistant":
			if m.Content != "" {
				input = append(input, respItemWire{Type: "message", Role: "assistant", Content: []respContentWire{{Type: "output_text", Text: m.Content}}})
			}
			for _, tc := range m.ToolCalls {
				input = append(input, respItemWire{Type: "function_call", CallID: tc.ID, Name: tc.Name, Arguments: jsonString(tc.Arguments)})
			}
		default:
			if m.Content != "" {
				input = append(input, respItemWire{Type: "message", Role: "user", Content: []respContentWire{{Type: "input_text", Text: m.Content}}})
			}
		}
	}
	store := false
	w := respReqWire{
		Model: r.Model, Input: input, Store: &store, System: r.System,
		MaxTokens: r.MaxTokens, Temperature: r.Temperature, TopP: r.TopP, Stream: r.Stream,
	}
	if len(r.Tools) > 0 {
		w.Tools = make([]respToolWire, len(r.Tools))
		for i, t := range r.Tools {
			params, err := schemaValue(t.Schema)
			if err != nil {
				return nil, err
			}
			w.Tools[i] = respToolWire{Type: "function", Name: t.Name, Description: t.Description, Parameters: params}
		}
		if r.ToolChoice != "" {
			if name, ok := strings.CutPrefix(r.ToolChoice, "name:"); ok {
				w.ToolChoice, _ = jsonx.Marshal(map[string]string{"type": "function", "name": name})
			} else {
				w.ToolChoice = jsonString(r.ToolChoice)
			}
		}
	}
	return jsonx.Marshal(w)
}

func (responsesAdapter) parseRequest(body []byte) (*Request, error) {
	var raw respReqWire
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	r := &Request{Model: raw.Model, System: raw.System, MaxTokens: raw.MaxTokens, Temperature: raw.Temperature, TopP: raw.TopP}
	for _, it := range raw.Input {
		switch it.Type {
		case "message":
			var text strings.Builder
			for _, c := range it.Content {
				if c.Type == "input_text" || c.Type == "output_text" || c.Type == "text" {
					text.WriteString(c.Text)
				}
			}
			r.Messages = append(r.Messages, Message{Role: it.Role, Content: text.String()})
		case "function_call":
			call := ToolCall{ID: firstNonEmpty(it.CallID, it.ID), Name: it.Name, Arguments: argsString(it.Arguments)}
			if n := len(r.Messages); n > 0 && r.Messages[n-1].Role == "assistant" {
				r.Messages[n-1].ToolCalls = append(r.Messages[n-1].ToolCalls, call)
			} else {
				r.Messages = append(r.Messages, Message{Role: "assistant", ToolCalls: []ToolCall{call}})
			}
		case "function_call_output":
			r.Messages = append(r.Messages, Message{Role: "tool", ToolCallID: it.CallID, Content: it.Output})
		}
	}
	for _, t := range raw.Tools {
		r.Tools = append(r.Tools, Tool{Name: t.Name, Description: t.Description, Schema: schemaObject(t.Parameters)})
	}
	r.ToolChoice = toolChoiceFromWire(raw.ToolChoice)
	return r, nil
}

func ParseResponses(body []byte) (*Response, error) {
	var raw respReplyWire
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	out := &Response{
		ID: raw.ID, Model: raw.Model,
		Usage: Usage{raw.Usage.InputTokens, raw.Usage.OutputTokens, raw.Usage.TotalTokens},
	}
	for _, it := range raw.Output {
		switch it.Type {
		case "message":
			for _, c := range it.Content {
				if c.Type == "output_text" {
					out.Content += c.Text
				}
			}
		case "function_call":
			out.ToolCalls = append(out.ToolCalls, ToolCall{ID: firstNonEmpty(it.CallID, it.ID), Name: it.Name, Arguments: argsString(it.Arguments)})
		}
	}
	out.FinishReason = responsesFinish(raw.Status, raw.IncompleteDetails.Reason, len(out.ToolCalls) > 0)
	return out, nil
}

func responsesFinish(status, incomplete string, hasCalls bool) string {
	switch {
	case hasCalls:
		return "tool_calls"
	case status == "completed":
		return "stop"
	case status == "incomplete":
		switch incomplete {
		case "max_output_tokens":
			return "length"
		case "content_filter":
			return "content_filter"
		default:
			return "other"
		}
	case status == "":
		return ""
	default:
		return "other"
	}
}

func (responsesAdapter) newStepper(s *sse) func() ([]Event, bool, error) {
	var stop string
	var usage Usage
	return func() ([]Event, bool, error) {
		for {
			type eventWire struct {
				Type     string        `json:"type"`
				Delta    string        `json:"delta"`
				Response respReplyWire `json:"response"`
				Error    *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			ev, ok, err := nextSSEChunk[eventWire](s, "responses", nil)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				return finalizeStream(nil, nil, "", usage, stop)
			}
			switch ev.Type {
			case "response.output_text.delta":
				if ev.Delta != "" {
					return []Event{{Kind: EventText, Text: ev.Delta}}, true, nil
				}
			case "response.completed":
				var evs []Event
				hasCalls := false
				for _, it := range ev.Response.Output {
					if it.Type == "function_call" {
						hasCalls = true
						evs = append(evs, Event{Kind: EventToolCall, ToolCall: ToolCall{ID: firstNonEmpty(it.CallID, it.ID), Name: it.Name, Arguments: argsString(it.Arguments)}})
					}
				}
				usage = Usage{ev.Response.Usage.InputTokens, ev.Response.Usage.OutputTokens, ev.Response.Usage.TotalTokens}
				stop = responsesFinish(ev.Response.Status, ev.Response.IncompleteDetails.Reason, hasCalls)
				if len(evs) > 0 {
					return evs, true, nil
				}
			case "response.incomplete":
				usage = Usage{ev.Response.Usage.InputTokens, ev.Response.Usage.OutputTokens, ev.Response.Usage.TotalTokens}
				stop = responsesFinish(ev.Response.Status, ev.Response.IncompleteDetails.Reason, false)
			case "response.failed", "error":
				var rm, tm string
				if ev.Response.Error != nil {
					rm = ev.Response.Error.Message
				}
				if ev.Error != nil {
					tm = ev.Error.Message
				}
				return nil, false, fmt.Errorf("llm: responses: %s", firstNonEmpty(rm, tm, "upstream error"))
			}
		}
	}
}

// ---- Anthropic Messages ------------------------------------------------------

type anthropicAdapter struct{}

func (anthropicAdapter) path(Request) string                  { return "/v1/messages" }
func (anthropicAdapter) build(req Request) ([]byte, error)    { return req.ToAnthropic() }
func (anthropicAdapter) parse(body []byte) (*Response, error) { return ParseAnthropic(body) }
func (anthropicAdapter) headers(c *Client) http.Header {
	h := http.Header{"anthropic-version": {"2023-06-01"}}
	if c.apiKey != "" {
		h.Set("x-api-key", c.apiKey)
	}
	return h
}

type anthBlockWire struct {
	Type      string      `json:"type"`
	Text      string      `json:"text,omitempty"`
	ID        string      `json:"id,omitempty"`
	Name      string      `json:"name,omitempty"`
	Input     jsonx.Value `json:"input,omitempty"`
	ToolUseID string      `json:"tool_use_id,omitempty"`
	Content   jsonx.Value `json:"content,omitempty"`
}

type anthMsgWire struct {
	Role    string          `json:"role"`
	Content []anthBlockWire `json:"content"`
}

type anthToolWire struct {
	Name        string      `json:"name"`
	Description string      `json:"description,omitempty"`
	InputSchema jsonx.Value `json:"input_schema"`
}

type anthReqWire struct {
	Model       string         `json:"model"`
	MaxTokens   int            `json:"max_tokens"`
	System      string         `json:"system,omitempty"`
	Messages    []anthMsgWire  `json:"messages,omitempty"`
	Temperature *float64       `json:"temperature,omitempty"`
	TopP        *float64       `json:"top_p,omitempty"`
	Stop        []string       `json:"stop_sequences,omitempty"`
	Tools       []anthToolWire `json:"tools,omitempty"`
	ToolChoice  jsonx.Value    `json:"tool_choice,omitempty"`
	Stream      bool           `json:"stream,omitempty"`
}

func (r Request) ToAnthropic() ([]byte, error) {
	maxTokens := r.MaxTokens
	if maxTokens <= 0 {
		maxTokens = defaultAnthropicMaxTokens
	}
	w := anthReqWire{
		Model: r.Model, MaxTokens: maxTokens, System: r.System,
		Messages: anthropicMessages(r.Messages), Stop: r.Stop, Stream: r.Stream,
	}
	if r.Temperature != nil {
		w.Temperature = r.Temperature
	} else {
		w.TopP = r.TopP
	}
	if len(r.Tools) > 0 {
		w.Tools = make([]anthToolWire, len(r.Tools))
		for i, t := range r.Tools {
			schema, err := schemaValue(t.Schema)
			if err != nil {
				return nil, err
			}
			if len(schema) == 0 {
				schema = jsonx.Value(`{"type":"object"}`)
			}
			w.Tools[i] = anthToolWire{Name: t.Name, Description: t.Description, InputSchema: schema}
		}
		if r.ToolChoice != "" {
			tc := map[string]string{"type": "auto"}
			if name, ok := strings.CutPrefix(r.ToolChoice, "name:"); ok {
				tc = map[string]string{"type": "tool", "name": name}
			} else if r.ToolChoice == "required" {
				tc["type"] = "any"
			} else if r.ToolChoice == "none" {
				tc["type"] = "none"
			}
			w.ToolChoice, _ = jsonx.Marshal(tc)
		}
	}
	return jsonx.Marshal(w)
}

func anthropicMessages(msgs []Message) []anthMsgWire {
	var out []anthMsgWire
	var userBlocks []anthBlockWire
	flushUser := func() {
		if len(userBlocks) > 0 {
			out = append(out, anthMsgWire{Role: "user", Content: userBlocks})
			userBlocks = nil
		}
	}
	for _, m := range msgs {
		switch m.Role {
		case "system":
			if m.Content != "" {
				userBlocks = append(userBlocks, anthBlockWire{Type: "text", Text: m.Content})
			}
		case "assistant":
			flushUser()
			blocks := make([]anthBlockWire, 0, 1+len(m.ToolCalls))
			if m.Content != "" {
				blocks = append(blocks, anthBlockWire{Type: "text", Text: m.Content})
			}
			for _, tc := range m.ToolCalls {
				blocks = append(blocks, anthBlockWire{Type: "tool_use", ID: tc.ID, Name: tc.Name, Input: rawObject(tc.Arguments)})
			}
			if len(blocks) > 0 {
				if n := len(out); n > 0 && out[n-1].Role == "assistant" {
					out[n-1].Content = append(out[n-1].Content, blocks...)
				} else {
					out = append(out, anthMsgWire{Role: "assistant", Content: blocks})
				}
			}
		case "tool":
			userBlocks = append(userBlocks, anthBlockWire{Type: "tool_result", ToolUseID: m.ToolCallID, Content: jsonString(m.Content)})
		default:
			if m.Content != "" {
				userBlocks = append(userBlocks, anthBlockWire{Type: "text", Text: m.Content})
			}
		}
	}
	flushUser()
	return out
}

func (anthropicAdapter) parseRequest(body []byte) (*Request, error) {
	var raw anthReqWire
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	r := &Request{Model: raw.Model, System: raw.System, MaxTokens: raw.MaxTokens, Temperature: raw.Temperature, TopP: raw.TopP, Stop: raw.Stop}
	for _, m := range raw.Messages {
		if m.Role == "assistant" {
			msg := Message{Role: "assistant"}
			for _, b := range m.Content {
				switch b.Type {
				case "text":
					msg.Content += b.Text
				case "tool_use":
					msg.ToolCalls = append(msg.ToolCalls, ToolCall{ID: b.ID, Name: b.Name, Arguments: compactJSON(b.Input)})
				}
			}
			r.Messages = append(r.Messages, msg)
			continue
		}
		var texts []string
		for _, b := range m.Content {
			switch b.Type {
			case "text":
				texts = append(texts, b.Text)
			case "tool_result":
				r.Messages = append(r.Messages, Message{Role: "tool", ToolCallID: b.ToolUseID, Content: contentText(b.Content)})
			}
		}
		if len(texts) > 0 {
			r.Messages = append(r.Messages, Message{Role: "user", Content: strings.Join(texts, "\n")})
		}
	}
	for _, t := range raw.Tools {
		r.Tools = append(r.Tools, Tool{Name: t.Name, Description: t.Description, Schema: schemaObject(t.InputSchema)})
	}
	r.ToolChoice = toolChoiceFromWire(raw.ToolChoice)
	return r, nil
}

func ParseAnthropic(body []byte) (*Response, error) {
	var raw struct {
		ID         string          `json:"id"`
		Model      string          `json:"model"`
		StopReason string          `json:"stop_reason"`
		Content    []anthBlockWire `json:"content"`
		Usage      struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	out := &Response{
		ID: raw.ID, Model: raw.Model, FinishReason: anthropicFinish(raw.StopReason),
		Usage: Usage{raw.Usage.InputTokens, raw.Usage.OutputTokens, raw.Usage.InputTokens + raw.Usage.OutputTokens},
	}
	for _, b := range raw.Content {
		switch b.Type {
		case "text":
			out.Content += b.Text
		case "tool_use":
			out.ToolCalls = append(out.ToolCalls, ToolCall{ID: b.ID, Name: b.Name, Arguments: compactJSON(b.Input)})
		}
	}
	return out, nil
}

var anthFinishMap = map[string]string{
	"end_turn": "stop", "stop_sequence": "stop", "max_tokens": "length",
	"tool_use": "tool_calls", "refusal": "refusal",
}

func anthropicFinish(s string) string { return mapFinish(s, anthFinishMap) }

func (anthropicAdapter) newStepper(s *sse) func() ([]Event, bool, error) {
	pending := map[int]*toolBuf{}
	var order []int
	var usage Usage
	var stop string
	finalize := func() ([]Event, bool, error) {
		usage.TotalTokens = usage.InputTokens + usage.OutputTokens
		return finalizeStream(order, pending, "{}", usage, anthropicFinish(stop))
	}
	return func() ([]Event, bool, error) {
		for {
			type eventWire struct {
				Type    string `json:"type"`
				Index   *int   `json:"index"`
				Message struct {
					Usage struct {
						InputTokens int `json:"input_tokens"`
					} `json:"usage"`
				} `json:"message"`
				ContentBlock anthBlockWire `json:"content_block"`
				Delta        struct {
					Type        string `json:"type"`
					Text        string `json:"text"`
					PartialJSON string `json:"partial_json"`
					StopReason  string `json:"stop_reason"`
				} `json:"delta"`
				Usage struct {
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
				Error *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			ev, ok, err := nextSSEChunk[eventWire](s, "anthropic", nil)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				return finalize()
			}
			switch ev.Type {
			case "message_start":
				usage.InputTokens = ev.Message.Usage.InputTokens
			case "content_block_start":
				if ev.ContentBlock.Type == "tool_use" && ev.Index != nil {
					idx := *ev.Index
					pending[idx] = &toolBuf{id: ev.ContentBlock.ID, name: ev.ContentBlock.Name, initialInput: ev.ContentBlock.Input}
					order = append(order, idx)
				}
			case "content_block_delta":
				switch ev.Delta.Type {
				case "text_delta":
					if ev.Delta.Text != "" {
						return []Event{{Kind: EventText, Text: ev.Delta.Text}}, true, nil
					}
				case "input_json_delta":
					if ev.Index != nil {
						if b := pending[*ev.Index]; b != nil {
							b.args.WriteString(ev.Delta.PartialJSON)
						}
					}
				}
			case "message_delta":
				if ev.Delta.StopReason != "" {
					stop = ev.Delta.StopReason
				}
				if ev.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Usage.OutputTokens
				}
			case "message_stop":
				return finalize()
			case "error":
				msg := "upstream error"
				if ev.Error != nil && ev.Error.Message != "" {
					msg = ev.Error.Message
				}
				return nil, false, fmt.Errorf("llm: anthropic: %s", msg)
			}
		}
	}
}

// ---- Google Gemini -----------------------------------------------------------

type geminiAdapter struct{}

func (geminiAdapter) path(req Request) string {
	model := url.PathEscape(strings.TrimPrefix(req.Model, "models/"))
	if req.Stream {
		return "/models/" + model + ":streamGenerateContent?alt=sse"
	}
	return "/models/" + model + ":generateContent"
}
func (geminiAdapter) headers(c *Client) http.Header {
	h := http.Header{}
	if c.apiKey != "" {
		h.Set("x-goog-api-key", c.apiKey)
	}
	return h
}
func (geminiAdapter) build(req Request) ([]byte, error)    { return req.ToGemini() }
func (geminiAdapter) parse(body []byte) (*Response, error) { return ParseGemini(body) }

type geminiFuncCallWire struct {
	ID   string      `json:"id,omitempty"`
	Name string      `json:"name"`
	Args jsonx.Value `json:"args"`
}

type geminiFuncRespWire struct {
	ID       string      `json:"id,omitempty"`
	Name     string      `json:"name"`
	Response jsonx.Value `json:"response"`
}

type geminiPartWire struct {
	Text             string              `json:"text,omitempty"`
	FunctionCall     *geminiFuncCallWire `json:"functionCall,omitempty"`
	FunctionResponse *geminiFuncRespWire `json:"functionResponse,omitempty"`
}

type geminiContentWire struct {
	Role  string           `json:"role,omitempty"`
	Parts []geminiPartWire `json:"parts"`
}

type geminiFuncDeclWire struct {
	Name        string      `json:"name"`
	Description string      `json:"description,omitempty"`
	Parameters  jsonx.Value `json:"parameters,omitempty"`
}

type geminiGenConfigWire struct {
	Temperature     *float64 `json:"temperature,omitempty"`
	TopP            *float64 `json:"topP,omitempty"`
	MaxOutputTokens int      `json:"maxOutputTokens,omitempty"`
	StopSequences   []string `json:"stopSequences,omitempty"`
}

type geminiCallCfgWire struct {
	Mode                 string   `json:"mode"`
	AllowedFunctionNames []string `json:"allowedFunctionNames,omitempty"`
}

type geminiWireBody struct {
	SystemInstruction *geminiContentWire  `json:"systemInstruction,omitempty"`
	Contents          []geminiContentWire `json:"contents"`
	Tools             []struct {
		FunctionDeclarations []geminiFuncDeclWire `json:"functionDeclarations"`
	} `json:"tools,omitempty"`
	ToolConfig *struct {
		FunctionCallingConfig geminiCallCfgWire `json:"functionCallingConfig"`
	} `json:"toolConfig,omitempty"`
	GenerationConfig *geminiGenConfigWire `json:"generationConfig,omitempty"`
}

type geminiReplyWire struct {
	Candidates []struct {
		Content      geminiContentWire `json:"content"`
		FinishReason string            `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
		TotalTokenCount      int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
	ModelVersion string `json:"modelVersion"`
	ResponseID   string `json:"responseId"`
}

func (r Request) ToGemini() ([]byte, error) {
	w := geminiWireBody{Contents: geminiContents(r.Messages)}
	if r.System != "" {
		w.SystemInstruction = &geminiContentWire{Parts: []geminiPartWire{{Text: r.System}}}
	}
	if len(r.Tools) > 0 {
		decls := make([]geminiFuncDeclWire, len(r.Tools))
		for i, t := range r.Tools {
			params, err := schemaValue(t.Schema)
			if err != nil {
				return nil, err
			}
			decls[i] = geminiFuncDeclWire{Name: t.Name, Description: t.Description, Parameters: params}
		}
		w.Tools = []struct {
			FunctionDeclarations []geminiFuncDeclWire `json:"functionDeclarations"`
		}{{FunctionDeclarations: decls}}
	}
	if r.ToolChoice != "" {
		cfg := geminiCallCfgWire{Mode: "AUTO"}
		if name, ok := strings.CutPrefix(r.ToolChoice, "name:"); ok {
			cfg = geminiCallCfgWire{Mode: "ANY", AllowedFunctionNames: []string{name}}
		} else if r.ToolChoice == "none" {
			cfg.Mode = "NONE"
		} else if r.ToolChoice == "required" {
			cfg.Mode = "ANY"
		}
		w.ToolConfig = &struct {
			FunctionCallingConfig geminiCallCfgWire `json:"functionCallingConfig"`
		}{FunctionCallingConfig: cfg}
	}
	if r.Temperature != nil || r.TopP != nil || r.MaxTokens > 0 || len(r.Stop) > 0 {
		w.GenerationConfig = &geminiGenConfigWire{Temperature: r.Temperature, TopP: r.TopP, MaxOutputTokens: r.MaxTokens, StopSequences: r.Stop}
	}
	return jsonx.Marshal(w)
}

func geminiContents(msgs []Message) []geminiContentWire {
	callNames := make(map[string]string, len(msgs))
	for _, m := range msgs {
		for _, tc := range m.ToolCalls {
			callNames[tc.ID] = tc.Name
		}
	}
	var out []geminiContentWire
	add := func(role string, parts []geminiPartWire) {
		if len(parts) == 0 {
			return
		}
		if n := len(out); n > 0 && out[n-1].Role == role {
			out[n-1].Parts = append(out[n-1].Parts, parts...)
			return
		}
		out = append(out, geminiContentWire{Role: role, Parts: parts})
	}
	for _, m := range msgs {
		switch m.Role {
		case "system":
			if m.Content != "" {
				add("user", []geminiPartWire{{Text: m.Content}})
			}
		case "assistant":
			parts := make([]geminiPartWire, 0, 1+len(m.ToolCalls))
			if m.Content != "" {
				parts = append(parts, geminiPartWire{Text: m.Content})
			}
			for _, tc := range m.ToolCalls {
				parts = append(parts, geminiPartWire{FunctionCall: &geminiFuncCallWire{ID: tc.ID, Name: tc.Name, Args: rawObject(tc.Arguments)}})
			}
			add("model", parts)
		case "tool":
			name := firstNonEmpty(callNames[m.ToolCallID], m.Name, "tool")
			resp, _ := jsonx.Marshal(map[string]string{"output": m.Content})
			add("user", []geminiPartWire{{FunctionResponse: &geminiFuncRespWire{ID: m.ToolCallID, Name: name, Response: resp}}})
		default:
			if m.Content != "" {
				add("user", []geminiPartWire{{Text: m.Content}})
			}
		}
	}
	return out
}

func (geminiAdapter) parseRequest(body []byte) (*Request, error) {
	var raw geminiWireBody
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	r := &Request{}
	if raw.SystemInstruction != nil {
		for _, p := range raw.SystemInstruction.Parts {
			r.System += p.Text
		}
	}
	if raw.GenerationConfig != nil {
		r.Temperature = raw.GenerationConfig.Temperature
		r.TopP = raw.GenerationConfig.TopP
		r.MaxTokens = raw.GenerationConfig.MaxOutputTokens
		r.Stop = raw.GenerationConfig.StopSequences
	}
	for _, c := range raw.Contents {
		if c.Role == "model" {
			msg := Message{Role: "assistant"}
			for _, p := range c.Parts {
				msg.Content += p.Text
				if p.FunctionCall != nil && p.FunctionCall.Name != "" {
					msg.ToolCalls = append(msg.ToolCalls, ToolCall{ID: p.FunctionCall.ID, Name: p.FunctionCall.Name, Arguments: compactJSON(p.FunctionCall.Args)})
				}
			}
			r.Messages = append(r.Messages, msg)
			continue
		}
		for _, p := range c.Parts {
			if p.Text != "" {
				r.Messages = append(r.Messages, Message{Role: "user", Content: p.Text})
			}
			if p.FunctionResponse != nil && p.FunctionResponse.Name != "" {
				r.Messages = append(r.Messages, Message{Role: "tool", ToolCallID: p.FunctionResponse.ID, Name: p.FunctionResponse.Name, Content: responseOutput(p.FunctionResponse.Response)})
			}
		}
	}
	for _, t := range raw.Tools {
		for _, d := range t.FunctionDeclarations {
			r.Tools = append(r.Tools, Tool{Name: d.Name, Description: d.Description, Schema: schemaObject(d.Parameters)})
		}
	}
	if raw.ToolConfig != nil {
		switch raw.ToolConfig.FunctionCallingConfig.Mode {
		case "NONE":
			r.ToolChoice = "none"
		case "ANY":
			if ns := raw.ToolConfig.FunctionCallingConfig.AllowedFunctionNames; len(ns) > 0 {
				r.ToolChoice = "name:" + ns[0]
			} else {
				r.ToolChoice = "required"
			}
		}
	}
	return r, nil
}

func ParseGemini(body []byte) (*Response, error) {
	var raw geminiReplyWire
	if err := jsonx.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	out := &Response{
		ID: raw.ResponseID, Model: raw.ModelVersion,
		Usage: Usage{raw.UsageMetadata.PromptTokenCount, raw.UsageMetadata.CandidatesTokenCount, raw.UsageMetadata.TotalTokenCount},
	}
	if len(raw.Candidates) > 0 {
		c := raw.Candidates[0]
		for _, p := range c.Content.Parts {
			if p.Text != "" {
				out.Content += p.Text
			}
			if p.FunctionCall != nil && p.FunctionCall.Name != "" {
				out.ToolCalls = append(out.ToolCalls, ToolCall{ID: p.FunctionCall.ID, Name: p.FunctionCall.Name, Arguments: compactJSON(p.FunctionCall.Args)})
			}
		}
		out.FinishReason = geminiFinish(c.FinishReason)
	}
	return out, nil
}

var geminiFinishMap = map[string]string{
	"STOP": "stop", "MAX_TOKENS": "length",
	"SAFETY": "content_filter", "BLOCKLIST": "content_filter",
}

func geminiFinish(s string) string { return mapFinish(s, geminiFinishMap) }

func (geminiAdapter) newStepper(s *sse) func() ([]Event, bool, error) {
	var usage Usage
	var stop string
	return func() ([]Event, bool, error) {
		for {
			chunk, ok, err := nextSSEChunk[geminiReplyWire](s, "gemini", nil)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				return finalizeStream(nil, nil, "", usage, geminiFinish(stop))
			}
			var evs []Event
			if len(chunk.Candidates) > 0 {
				c := chunk.Candidates[0]
				for _, p := range c.Content.Parts {
					if p.Text != "" {
						evs = append(evs, Event{Kind: EventText, Text: p.Text})
					}
					if p.FunctionCall != nil && p.FunctionCall.Name != "" {
						evs = append(evs, Event{Kind: EventToolCall, ToolCall: ToolCall{ID: p.FunctionCall.ID, Name: p.FunctionCall.Name, Arguments: compactJSON(p.FunctionCall.Args)}})
					}
				}
				if c.FinishReason != "" {
					stop = c.FinishReason
				}
			}
			u := Usage{chunk.UsageMetadata.PromptTokenCount, chunk.UsageMetadata.CandidatesTokenCount, chunk.UsageMetadata.TotalTokenCount}
			if !zeroUsage(u) {
				usage = u
			}
			if len(evs) > 0 {
				return evs, true, nil
			}
		}
	}
}
