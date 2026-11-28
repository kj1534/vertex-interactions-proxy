package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const googlePublisherModels = "/publishers/google/models/"

type modelsConfig struct {
	EnforceAllowlist bool        `yaml:"enforce_allowlist"`
	Items            []modelItem `yaml:"items"`
}

type modelItem struct {
	ID                         string   `yaml:"id" json:"-"`
	UpstreamModel              string   `yaml:"upstream_model" json:"-"`
	Account                    string   `yaml:"account" json:"-"`
	Name                       string   `yaml:"-" json:"name"`
	Version                    string   `yaml:"version" json:"version,omitempty"`
	DisplayName                string   `yaml:"display_name" json:"displayName,omitempty"`
	Description                string   `yaml:"description" json:"description,omitempty"`
	InputTokenLimit            int      `yaml:"input_token_limit" json:"inputTokenLimit,omitempty"`
	OutputTokenLimit           int      `yaml:"output_token_limit" json:"outputTokenLimit,omitempty"`
	SupportedGenerationMethods []string `yaml:"supported_generation_methods" json:"supportedGenerationMethods,omitempty"`
}

func (c *modelsConfig) validate() error {
	if c.EnforceAllowlist && len(c.Items) == 0 {
		return errors.New("models.items must contain at least one model when models.enforce_allowlist is enabled")
	}
	ids := make(map[string]bool, len(c.Items))
	for i := range c.Items {
		item := &c.Items[i]
		if !validID(item.ID) {
			return fmt.Errorf("models.items item %d has an invalid id", i+1)
		}
		if item.UpstreamModel != "" && !validID(item.UpstreamModel) {
			return fmt.Errorf("models.items item %d has an invalid upstream_model", i+1)
		}
		if ids[item.ID] {
			return fmt.Errorf("models.items item %d has a duplicate id", i+1)
		}
		if item.InputTokenLimit < 0 || item.OutputTokenLimit < 0 {
			return fmt.Errorf("models.items item %d has a negative token limit", i+1)
		}
		ids[item.ID] = true
		item.Name = "models/" + item.ID
	}
	return nil
}

type modelReference struct {
	name       string
	start, end int
}

func walkObjectFields(data []byte, visit func(name string, value json.RawMessage, offset int) error) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return errors.New("expected a JSON object")
	}
	var raw json.RawMessage
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return err
		}
		if err := decoder.Decode(&raw); err != nil {
			return err
		}
		if err := visit(key.(string), raw, int(decoder.InputOffset())-len(raw)); err != nil {
			return err
		}
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return errors.New("expected end of JSON object")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("expected a single JSON object")
	}
	return nil
}

func readModelReferences(data []byte, batch bool) ([]modelReference, error) {
	var refs []modelReference
	seenModel := false
	err := walkObjectFields(data, func(name string, raw json.RawMessage, offset int) error {
		switch {
		case strings.EqualFold(name, "model"):
			var model *string
			if seenModel || json.Unmarshal(raw, &model) != nil || model == nil {
				return errors.New("expected at most one string model field")
			}
			seenModel = true
			refs = append(refs, modelReference{name: *model, start: offset, end: offset + len(raw)})
		case batch && strings.EqualFold(name, "requests"):
			var err error
			refs, err = appendBatchModelReferences(refs, raw, offset)
			return err
		}
		return nil
	})
	return refs, err
}

func appendBatchModelReferences(refs []modelReference, raw json.RawMessage, offset int) ([]modelReference, error) {
	if bytes.Equal(raw, []byte("null")) {
		return refs, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('[') {
		return nil, errors.New("expected a requests array")
	}
	var request json.RawMessage
	for decoder.More() {
		if err := decoder.Decode(&request); err != nil {
			return nil, err
		}
		if bytes.Equal(request, []byte("null")) {
			continue
		}
		models, err := readModelReferences(request, false)
		if err != nil {
			return nil, err
		}
		if len(models) != 0 {
			ref := models[0]
			start := offset + int(decoder.InputOffset()) - len(request)
			ref.start += start
			ref.end += start
			refs = append(refs, ref)
		}
	}
	return refs, nil
}

// Only an unambiguous store:false without a previous ID can move between accounts.
func isStatelessInteraction(data []byte) bool {
	var store *bool
	var previous *string
	seenPrevious := false
	err := walkObjectFields(data, func(name string, raw json.RawMessage, _ int) error {
		switch {
		case strings.EqualFold(name, "store"):
			if name != "store" || store != nil || json.Unmarshal(raw, &store) != nil || store == nil {
				return errors.New("ambiguous store field")
			}
		case strings.EqualFold(name, "previous_interaction_id"), strings.EqualFold(name, "previousInteractionId"):
			if (name != "previous_interaction_id" && name != "previousInteractionId") || seenPrevious || json.Unmarshal(raw, &previous) != nil {
				return errors.New("ambiguous previous interaction ID")
			}
			seenPrevious = true
		}
		return nil
	})
	return err == nil && store != nil && !*store && (previous == nil || *previous == "")
}

func (ref modelReference) replace(data []byte, model string) []byte {
	replacement, _ := json.Marshal(model)
	updated := make([]byte, 0, len(data)-(ref.end-ref.start)+len(replacement))
	updated = append(updated, data[:ref.start]...)
	updated = append(updated, replacement...)
	return append(updated, data[ref.end:]...)
}

func (ref modelReference) aliasReplacement(alias, upstreamID, publisherModels string) string {
	if upstreamID == "" {
		return ""
	}
	if ref.name == alias || ref.name == "models/"+alias {
		return upstreamID
	}
	if strings.HasPrefix(ref.name, "projects/") && strings.HasSuffix(ref.name, "/models/"+alias) {
		return publisherModels + upstreamID
	}
	return ""
}

func splitModelName(name string) (prefix, id string) {
	if id, ok := strings.CutPrefix(name, "models/"); ok {
		return "models/", id
	}
	parts := strings.Split(name, "/")
	if len(parts) == 8 && parts[0] == "projects" && parts[1] != "" && parts[2] == "locations" && parts[3] != "" &&
		parts[4] == "publishers" && parts[5] != "" && parts[6] == "models" {
		id := parts[7]
		return name[:len(name)-len(id)], id
	}
	return "", name
}
