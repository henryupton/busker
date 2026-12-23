package eventbridge

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/henryupton/busker"
)

// resources lists everything a deployment needs, in the order it must be created.
// Resources refer to each other by name; handlers turn names into ARNs, because
// EventBridge puts a generated ID in most of them.
func resources(b busker.Broker, account string) ([]busker.Resource, error) {
	if b.Teardown {
		return nil, nil
	}
	dep := b.Bus.Name
	busName := busker.Name(dep, 256, "bus")
	local, remote := publishers(b.Sources, account)

	out := []busker.Resource{{
		Kind: "bus", Name: busName, HoldsData: true,
		Spec: map[string]any{"retention_days": b.Bus.RetentionDays, "publishers": remote, "labels": b.Bus.Labels},
	}}
	for _, role := range slices.Sorted(maps.Keys(local)) {
		out = append(out, busker.Resource{
			Kind: "publish-policy", Name: busker.Name(dep, 128, "publish", role[strings.LastIndex(role, "/")+1:]),
			Spec: map[string]any{"role": role, "bus": busName, "sources": local[role]}, Fixed: []string{"role"},
		})
	}

	var queues, endpoints, roles, subscribers []busker.Resource
	seen := map[string]bool{}
	for _, r := range b.Routes {
		dlq := busker.Name(dep, 75, r.Name, "dead")
		if r.Ordered {
			dlq += ".fifo"
		}
		queues = append(queues, busker.Resource{
			Kind: "queue", Name: dlq, HoldsData: true, Spec: map[string]any{"fifo": r.Ordered, "labels": r.Labels}, Fixed: []string{"fifo"},
		})
		if !r.Enabled || len(r.Sources) == 0 {
			continue
		}
		end := r.Destination.Endpoint
		target := end.Address
		if end.Port == "http" {
			target = busker.Name(dep, 64, r.Destination.Name)
			if !seen[target] {
				seen[target] = true
				endpoints = append(endpoints,
					busker.Resource{Kind: "connection", Name: target, Spec: map[string]any{"header": end.AuthHeader, "secret": end.Secret}},
					busker.Resource{Kind: "api-destination", Name: target, Spec: map[string]any{
						"url": end.Address, "connection": target, "max_per_second": end.MaxPerSecond,
					}})
			}
		}
		role := busker.Name(dep, 64, r.Name, "deliver")
		roles = append(roles, busker.Resource{
			Kind: "delivery-role", Name: role, Spec: map[string]any{"port": end.Port, "target": target, "dead_letter": dlq},
		})
		// One subscriber per source, so a source can't put another's name in the body.
		for _, src := range r.Sources {
			spec := map[string]any{
				"bus": busName, "source": src, "types": r.Types, "ordered": r.Ordered, "attempts": r.Attempts,
				"port": end.Port, "target": target, "role": role, "dead_letter": dlq, "transform": "", "labels": r.Labels,
			}
			if len(r.Payload) > 0 {
				expr, err := expression(r.Payload)
				if err != nil {
					return nil, err
				}
				spec["transform"] = expr
			}
			subscribers = append(subscribers, busker.Resource{
				Kind: "subscriber", Name: busker.Name(dep, 256, r.Name, src, fixedHash(r.Ordered, target)), Spec: spec,
			})
		}
	}
	return slices.Concat(out, queues, endpoints, roles, subscribers), nil
}

// fixedHash covers what AWS can't change on a subscriber. Changing one makes a new name, so
// the new subscriber is created before the old one is deleted and no event is missed.
func fixedHash(ordered bool, target string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%t %s", ordered, target))
	return hex.EncodeToString(sum[:4])
}

// publishers groups enabled sources by role. Roles in the bus's own account get an IAM
// policy; roles elsewhere go in the bus's resource policy.
func publishers(sources []busker.Source, account string) (local, remote map[string][]string) {
	local, remote = map[string][]string{}, map[string][]string{}
	for _, s := range sources {
		if !s.Enabled {
			continue
		}
		into := remote
		if arnField(s.Principal.ID, 4) == account {
			into = local
		}
		into[s.Principal.ID] = append(into[s.Principal.ID], s.Name)
	}
	return local, remote
}

// filters matches the metadata AWS checked at publish time and the body the destination sees.
func filters(source string, types []string) (metadata, data string, err error) {
	meta := map[string][]string{"ce-source": {source}}
	body := map[string][]string{"source": {source}}
	if len(types) > 0 {
		meta["ce-type"], body["type"] = types, types
	}
	m, err := json.Marshal(meta)
	if err != nil {
		return "", "", err
	}
	d, err := json.Marshal(body)
	return string(m), string(d), err
}
