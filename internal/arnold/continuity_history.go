package arnold

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

// History is display data only. Slack file URLs, interaction payloads, card
// values and hidden events never enter a recovery prompt.
func (s *Slack) RecoveryHistory(ctx context.Context, channel, root string) (ThreadContext, error) {
	var result ThreadContext
	var history strings.Builder
	seen := map[string]bool{}
	messages := map[string]bool{}
	cursor := ""
	for {
		args := map[string]any{"channel": channel, "ts": root, "limit": 100}
		if cursor != "" {
			args["cursor"] = cursor
		}
		var page struct {
			Messages *[]Event `json:"messages"`
			More     bool     `json:"has_more"`
			Metadata struct {
				Cursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := s.API(ctx, "conversations.replies", args, false, &page); err != nil {
			return result, err
		}
		if page.Messages == nil {
			return result, errors.New("missing thread page")
		}
		for _, e := range *page.Messages {
			if !slackTimestamp.MatchString(e.TS) || (e.ThreadTS != "" && e.ThreadTS != root) || (e.Channel != "" && e.Channel != channel) {
				return result, errors.New("thread history mismatch")
			}
			if e.Hidden || messages[e.TS] {
				continue
			}
			if e.TS != root && e.ThreadTS != root {
				return result, errors.New("unverified reply")
			}
			messages[e.TS] = true
			item := struct {
				TS, User, Bot, Text string
				Blocks              []AlertBlock      `json:",omitempty"`
				Attachments         []AlertAttachment `json:",omitempty"`
				Files               []string          `json:",omitempty"`
			}{TS: e.TS, User: e.User, Bot: e.BotID, Text: e.Text, Blocks: e.Blocks, Attachments: e.Attachments}
			for _, file := range e.Files {
				item.Files = append(item.Files, file.ID)
			}
			data, err := json.Marshal(item)
			if err != nil {
				return result, err
			}
			history.Write(data)
			history.WriteByte('\n')
			// Message CLI takes a single argv. Refuse incomplete transfers; never
			// silently truncate the history to make a replacement appear successful.
			if history.Len() > 96<<10 {
				return result, errors.New("recovery context exceeds safe native message size")
			}
			result.Files = append(result.Files, e.Files...)
		}
		cursor = page.Metadata.Cursor
		if cursor == "" {
			if page.More || !messages[root] {
				return result, errors.New("incomplete thread history")
			}
			break
		}
		if seen[cursor] || len(seen) >= 1000 {
			return result, errors.New("incomplete thread pagination")
		}
		seen[cursor] = true
	}
	result.Text = history.String()
	return result, nil
}
