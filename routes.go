package main

import (
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

type routeKind uint8

const (
	unknown routeKind = iota
	health
	metrics
	interactions
	interaction
	cancelInteraction
	models
	model
	modelAction
	cachedContents
	cachedContent
	unsupported
)

type route struct {
	kind    routeKind
	path    string // Log template, with no caller-supplied identifier.
	id      string
	action  string
	methods []string
	// native marks a Vertex path (standard or Express). Its project and
	// location are checked for shape only and never leave the gateway.
	native bool
	// version is the inbound API version of a native path.
	version string
	// invalid marks a native path whose project or location is malformed.
	invalid bool
}

func (r route) stateful() bool {
	switch r.kind {
	case interactions, interaction, cancelInteraction, cachedContents, cachedContent:
		return true
	case modelAction:
		return r.action == "predictLongRunning" || r.action == "fetchPredictOperation"
	}
	return false
}

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_~.=-]+$`)

func validID(id string) bool {
	return id != "." && id != ".." && idPattern.MatchString(id)
}

// modelActions are the model operations the gateway forwards.
var modelActions = []string{
	"generateContent", "streamGenerateContent", "countTokens",
	"embedContent", "batchEmbedContents", "predict", "predictLongRunning", "fetchPredictOperation",
}

func identifyRoute(u *url.URL) route {
	path := u.EscapedPath()
	if path == "/healthz" {
		return route{kind: health, path: path, methods: []string{http.MethodGet, http.MethodHead}}
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if strings.HasPrefix(path, "/") && len(parts) >= 2 {
		if len(parts) >= 3 &&
			(parts[0] == "upload" || parts[0] == "download") && classicVersion(parts[1]) &&
			isUnsupported(parts[2]) {
			return route{kind: unsupported, path: "/{upload-or-download}/{version}/{resource}"}
		}
		if incomingVersion(parts[0]) {
			return versionedRoute(parts[0], parts[1], parts[2:])
		}
	}
	return route{path: "/unknown"}
}

func incomingVersion(v string) bool {
	return classicVersion(v) || v == "v1beta1"
}

// classicVersion reports whether v accepts the classic Gemini paths, which
// carry no project or location.
func classicVersion(v string) bool {
	return v == "v1" || v == "v1beta"
}

func versionedRoute(version, resource string, tail []string) route {
	switch resource {
	case "projects", "publishers":
		if resource == "projects" {
			if len(tail) >= 3 && tail[1] == "locations" {
				return vertexRoute(true, version, tail[0], tail[2], tail[3:])
			}
		} else if len(tail) >= 2 && tail[0] == "google" {
			// publishers/{tail...} is the same resource tail as the standard form.
			return vertexRoute(false, version, "", "", append([]string{"publishers"}, tail...))
		}
		return route{path: "/unknown"}
	}
	if version == "v1beta1" {
		// Interactions is only served on its classic v1 and v1beta paths.
		return route{path: "/unknown"}
	}
	base := "/" + version + "/" + resource
	switch resource {
	case "interactions":
		switch {
		case len(tail) == 0:
			return route{kind: interactions, path: base, methods: []string{http.MethodGet, http.MethodPost}}
		case len(tail) == 1:
			return route{kind: interaction, path: base + "/{id}", id: decodeID(tail[0]), methods: []string{http.MethodGet, http.MethodDelete}}
		case len(tail) == 2 && tail[1] == "cancel":
			return route{kind: cancelInteraction, path: base + "/{id}/cancel", id: decodeID(tail[0]), methods: []string{http.MethodPost}}
		}
	case "models":
		switch len(tail) {
		case 0:
			return route{kind: models, path: base, methods: []string{http.MethodGet}}
		case 1:
			if escapedID, action, ok := strings.Cut(tail[0], ":"); ok {
				if routed := modelActionRoute(base, version, false, false, escapedID, action); routed.kind != unknown {
					return routed
				}
			}
			return route{kind: model, path: base + "/{id}", id: decodeID(tail[0]), methods: []string{http.MethodGet}}
		}
	case "cachedContents":
		switch len(tail) {
		case 0:
			return route{kind: cachedContents, path: base, methods: []string{http.MethodGet, http.MethodPost}}
		case 1:
			return route{kind: cachedContent, path: base + "/{id}", id: decodeID(tail[0]),
				methods: []string{http.MethodGet, http.MethodPatch, http.MethodDelete}}
		}
	default:
		if isUnsupported(resource) {
			return route{kind: unsupported, path: "/" + version + "/{unsupported-resource}"}
		}
	}
	return route{path: "/unknown"}
}

// modelActionRoute resolves {id}:{action}. base is the log template of the
// collection, version the inbound version of a native path, and invalid
// reports a malformed project or location on it.
func modelActionRoute(base, version string, native, invalid bool, escapedID, action string) route {
	id := decodeID(escapedID)
	switch {
	case slices.Contains(modelActions, action):
		return route{kind: modelAction, path: base + "/{id}:" + action, id: id, action: action,
			methods: []string{http.MethodPost}, native: native, version: version, invalid: invalid}
	case action == "batchGenerateContent":
		if id != "" {
			return route{kind: unsupported, path: base + "/{unsupported-method}"}
		}
	}
	return route{path: "/unknown"}
}

// vertexRoute resolves the resource tail of a native Vertex path. The
// standard form carries a project and location; the Express form (scoped
// false) carries neither.
func vertexRoute(scoped bool, version, project, location string, tail []string) route {
	prefix, invalid := "/"+version, false
	if scoped {
		prefix += "/projects/{project}/locations/{location}"
		invalid = !validSegment(project, projectPattern) || !validSegment(location, locationPattern)
	}
	if len(tail) == 4 && tail[0] == "publishers" && tail[1] == "google" && tail[2] == "models" {
		if escapedID, action, ok := strings.Cut(tail[3], ":"); ok {
			return modelActionRoute(prefix+"/publishers/google/models", version, true, invalid, escapedID, action)
		}
		return route{path: "/unknown"}
	}
	switch {
	case len(tail) == 1 && tail[0] == "cachedContents":
		return route{kind: cachedContents, path: prefix + "/cachedContents",
			methods: []string{http.MethodGet, http.MethodPost}, native: true, version: version, invalid: invalid}
	case len(tail) == 2 && tail[0] == "cachedContents":
		return route{kind: cachedContent, path: prefix + "/cachedContents/{id}", id: decodeID(tail[1]),
			methods: []string{http.MethodGet, http.MethodPatch, http.MethodDelete}, native: true, version: version, invalid: invalid}
	}
	return route{path: "/unknown"}
}

func validSegment(escaped string, pattern *regexp.Regexp) bool {
	decoded, err := url.PathUnescape(escaped)
	return err == nil && pattern.MatchString(decoded)
}

func decodeID(escaped string) string {
	id, err := url.PathUnescape(escaped)
	if err != nil || !validID(id) {
		return ""
	}
	return id
}

func isUnsupported(resource string) bool {
	base, _, _ := strings.Cut(resource, ":")
	switch base {
	case "files", "generatedFiles", "agents", "environments", "voices", "credentials", "webhooks", "triggers",
		"cachedContents", "tunedModels", "batches":
		return true
	case "interactions":
		return resource == "interactions:streamForEnvironmentRuntime"
	}
	return false
}
