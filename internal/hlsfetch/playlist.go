package hlsfetch

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type mediaPlaylist struct {
	url            *url.URL
	version        int
	targetDuration time.Duration
	endList        bool
	segments       []upstreamSegment
}

type upstreamSegment struct {
	sequence       int64
	uri            *url.URL
	durationLine   string
	prefix         []string
	byteRange      string
	key            *upstreamResource
	initialization *upstreamResource
}

type upstreamResource struct {
	kind       resourceKind
	uri        *url.URL
	byteRange  string
	attributes map[string]string
}

type resourceKind string

const (
	keyResource resourceKind = "key"
	mapResource resourceKind = "init"
)

// parsePlaylist recognises a master playlist or parses a media playlist. A
// master playlist selects its first variant; adaptive variant selection is not
// part of an audio relay and would make the cache continuity contract harder.
func parsePlaylist(raw []byte, source *url.URL) (*mediaPlaylist, *url.URL, error) {
	lines := splitPlaylistLines(string(raw))
	if len(lines) == 0 || lines[0] != "#EXTM3U" {
		return nil, nil, ErrNotHLS
	}
	for index, line := range lines {
		if strings.HasPrefix(line, "#EXT-X-STREAM-INF:") {
			for _, candidate := range lines[index+1:] {
				if candidate == "" || strings.HasPrefix(candidate, "#") {
					continue
				}
				variant, err := source.Parse(candidate)
				if err != nil {
					return nil, nil, fmt.Errorf("resolve variant URI: %w", err)
				}
				return nil, variant, nil
			}
			return nil, nil, fmt.Errorf("%w: master playlist has no variant URI", ErrPermanent)
		}
	}

	playlist := &mediaPlaylist{url: source, version: 3}
	var sequence int64
	var pending []string
	var currentKey, currentMap *upstreamResource
	for _, line := range lines[1:] {
		switch {
		case line == "":
			continue
		case strings.HasPrefix(line, "#EXT-X-TARGETDURATION:"):
			value := strings.TrimPrefix(line, "#EXT-X-TARGETDURATION:")
			seconds, err := strconv.Atoi(value)
			if err != nil || seconds <= 0 {
				return nil, nil, fmt.Errorf("%w: invalid EXT-X-TARGETDURATION %q", ErrPermanent, value)
			}
			playlist.targetDuration = time.Duration(seconds) * time.Second
		case strings.HasPrefix(line, "#EXT-X-MEDIA-SEQUENCE:"):
			value := strings.TrimPrefix(line, "#EXT-X-MEDIA-SEQUENCE:")
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return nil, nil, fmt.Errorf("%w: invalid EXT-X-MEDIA-SEQUENCE %q", ErrPermanent, value)
			}
			sequence = parsed
		case strings.HasPrefix(line, "#EXT-X-VERSION:"):
			value := strings.TrimPrefix(line, "#EXT-X-VERSION:")
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed <= 0 {
				return nil, nil, fmt.Errorf("%w: invalid EXT-X-VERSION %q", ErrPermanent, value)
			}
			playlist.version = parsed
		case line == "#EXT-X-ENDLIST":
			playlist.endList = true
		case strings.HasPrefix(line, "#EXT-X-SESSION-KEY:") || strings.HasPrefix(line, "#EXT-X-PART:"):
			return nil, nil, fmt.Errorf("%w: unsupported HLS feature %q", ErrPermanent, line)
		case strings.HasPrefix(line, "#EXT-X-KEY:"):
			resource, err := parseResource(line, "#EXT-X-KEY:", keyResource, source)
			if err != nil {
				return nil, nil, err
			}
			if resource == nil {
				currentKey = nil
			} else {
				currentKey = resource
			}
		case strings.HasPrefix(line, "#EXT-X-MAP:"):
			resource, err := parseResource(line, "#EXT-X-MAP:", mapResource, source)
			if err != nil {
				return nil, nil, err
			}
			currentMap = resource
		case strings.HasPrefix(line, "#EXT-X-BYTERANGE:"):
			pending = append(pending, line)
		case strings.HasPrefix(line, "#"):
			// Tags that apply to an individual segment are retained verbatim,
			// except KEY, MAP and BYTERANGE which are rewritten for local URLs.
			pending = append(pending, line)
		default:
			segmentURL, err := source.Parse(line)
			if err != nil {
				return nil, nil, fmt.Errorf("resolve segment URI: %w", err)
			}
			durationLine, byteRange, prefix := segmentAttributes(pending)
			if durationLine == "" {
				return nil, nil, fmt.Errorf("%w: segment %d has no EXTINF", ErrPermanent, sequence)
			}
			playlist.segments = append(playlist.segments, upstreamSegment{
				sequence:       sequence,
				uri:            segmentURL,
				durationLine:   durationLine,
				prefix:         prefix,
				byteRange:      byteRange,
				key:            cloneResource(currentKey),
				initialization: cloneResource(currentMap),
			})
			sequence++
			pending = nil
		}
	}
	if playlist.targetDuration == 0 {
		return nil, nil, fmt.Errorf("%w: media playlist is missing EXT-X-TARGETDURATION", ErrPermanent)
	}
	if len(playlist.segments) == 0 {
		return nil, nil, fmt.Errorf("%w: media playlist has no segments", ErrPermanent)
	}
	return playlist, nil, nil
}

func splitPlaylistLines(raw string) []string {
	raw = strings.TrimPrefix(raw, "\ufeff")
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.TrimRight(raw, "\n")
	if raw == "" {
		return nil
	}
	return strings.Split(raw, "\n")
}

func segmentAttributes(pending []string) (durationLine, byteRange string, prefix []string) {
	for _, line := range pending {
		switch {
		case strings.HasPrefix(line, "#EXTINF:"):
			durationLine = line
		case strings.HasPrefix(line, "#EXT-X-BYTERANGE:"):
			byteRange = strings.TrimPrefix(line, "#EXT-X-BYTERANGE:")
		default:
			prefix = append(prefix, line)
		}
	}
	return durationLine, byteRange, prefix
}

func parseResource(line, tag string, kind resourceKind, source *url.URL) (*upstreamResource, error) {
	attributes, err := parseAttributeList(strings.TrimPrefix(line, tag))
	if err != nil {
		return nil, fmt.Errorf("%w: parse %s: %w", ErrPermanent, strings.TrimSuffix(tag, ":"), err)
	}
	if kind == keyResource {
		method := strings.ToUpper(attributes["METHOD"])
		switch method {
		case "NONE":
			return nil, nil
		case "AES-128":
		default:
			return nil, fmt.Errorf("%w: unsupported HLS encryption method %q", ErrPermanent, method)
		}
		if keyFormat := attributes["KEYFORMAT"]; keyFormat != "" && keyFormat != "identity" {
			return nil, fmt.Errorf("%w: unsupported HLS KEYFORMAT %q", ErrPermanent, keyFormat)
		}
	}
	value, ok := attributes["URI"]
	if !ok || value == "" {
		return nil, fmt.Errorf("%w: %s has no URI", ErrPermanent, strings.TrimSuffix(tag, ":"))
	}
	resourceURL, err := source.Parse(value)
	if err != nil {
		return nil, fmt.Errorf("resolve %s URI: %w", kind, err)
	}
	return &upstreamResource{
		kind:       kind,
		uri:        resourceURL,
		byteRange:  attributes["BYTERANGE"],
		attributes: attributes,
	}, nil
}

func parseAttributeList(value string) (map[string]string, error) {
	attributes := make(map[string]string)
	for len(value) > 0 {
		value = strings.TrimLeft(value, " ")
		index := strings.IndexByte(value, '=')
		if index <= 0 {
			return nil, fmt.Errorf("attribute without value")
		}
		key := value[:index]
		value = value[index+1:]
		var parsed string
		if strings.HasPrefix(value, "\"") {
			value = value[1:]
			quote := strings.IndexByte(value, '"')
			if quote < 0 {
				return nil, fmt.Errorf("unterminated quoted value")
			}
			parsed = value[:quote]
			value = value[quote+1:]
		} else {
			comma := strings.IndexByte(value, ',')
			if comma < 0 {
				parsed, value = value, ""
			} else {
				parsed, value = value[:comma], value[comma:]
			}
		}
		attributes[strings.ToUpper(key)] = parsed
		if value == "" {
			break
		}
		if value[0] != ',' {
			return nil, fmt.Errorf("expected comma")
		}
		value = value[1:]
	}
	return attributes, nil
}

func cloneResource(resource *upstreamResource) *upstreamResource {
	if resource == nil {
		return nil
	}
	copy := *resource
	copy.attributes = make(map[string]string, len(resource.attributes))
	for key, value := range resource.attributes {
		copy.attributes[key] = value
	}
	return &copy
}
