package eventbridge

import (
	"cmp"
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

	bus := resource("bus", busName, busSpec{RetentionDays: b.Bus.RetentionDays, Publishers: remote, Labels: b.Bus.Labels})
	bus.HoldsData = true
	out := []busker.Resource{bus}
	for _, role := range slices.Sorted(maps.Keys(local)) {
		name := busker.Name(dep, 128, "publish", lastPart(role))
		out = append(out, resource("publish-policy", name, publishPolicySpec{Role: role, Bus: busName, Sources: local[role]}))
	}

	var queues, connections, endpoints, roles, subscribers []busker.Resource
	seen := map[string]bool{}
	for _, r := range b.Routes {
		dlq := busker.Name(dep, 75, r.Name, "dead")
		if r.Ordered {
			dlq += ".fifo"
		}
		queue := resource("queue", dlq, queueSpec{FIFO: r.Ordered, Labels: r.Labels})
		queue.HoldsData = true
		queues = append(queues, queue)
		if !r.Enabled || len(r.Sources) == 0 {
			continue
		}
		end := r.Destination.Endpoint
		target := end.Address
		if end.Port == "http" {
			target = busker.Name(dep, 64, r.Destination.Name)
			if !seen[target] {
				seen[target] = true
				connections = append(connections, resource("connection", target, connectionSpec{Header: end.AuthHeader, Secret: end.Secret}))
				endpoints = append(endpoints, resource("api-destination", target, apiDestinationSpec{
					URL: end.Address, Connection: target, MaxPerSecond: cmp.Or(end.MaxPerSecond, defaultPerSecond),
				}))
			}
		}
		fixed := fixedHash(r.Ordered, target)
		role := busker.Name(dep, 64, r.Name, "deliver", fixed)
		roles = append(roles, resource("delivery-role", role, deliveryRoleSpec{Port: end.Port, Target: target, DeadLetter: dlq}))
		transform := ""
		if len(r.Payload) > 0 {
			var err error
			if transform, err = expression(r.Payload); err != nil {
				return nil, err
			}
		}
		// One subscriber per source, so a source can't put another's name in the body.
		for _, src := range r.Sources {
			subscribers = append(subscribers, resource("subscriber", busker.Name(dep, 256, r.Name, src, fixed), subscriberSpec{
				Bus: busName, Source: src, Types: r.Types, Ordered: r.Ordered, Attempts: r.Attempts, Port: end.Port, Target: target,
				Role: role, DeadLetter: dlq, Transform: transform, Labels: r.Labels,
			}))
		}
	}
	return slices.Concat(out, queues, connections, endpoints, roles, subscribers), nil
}

// defaultPerSecond is AWS's own limit for an API destination that doesn't set one.
const defaultPerSecond = 300

// fixedHash covers what AWS can't change on a subscriber. Changing one makes a new name, so
// the new subscriber is created before the old one is deleted. The delivery role has it too,
// so the old subscriber keeps its permissions until then.
func fixedHash(ordered bool, target string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%t %s", ordered, target))
	return hex.EncodeToString(sum[:4])
}

// lastPart is what follows the last slash in an ARN, such as a role's name.
func lastPart(arn string) string { return arn[strings.LastIndex(arn, "/")+1:] }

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
