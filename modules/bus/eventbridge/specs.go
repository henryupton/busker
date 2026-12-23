package eventbridge

import (
	"encoding/json"

	"github.com/henryupton/busker"
)

// A spec is what busker compares for one kind of resource. resources builds what should
// exist, and each handler's List builds the same struct from what does.
//
// Drift names settings that busker always writes the same way and someone has since
// changed. It should be empty, so anything in it shows up in the plan and gets put back.
type (
	busSpec struct {
		RetentionDays int                 `json:"retention_days"`
		Publishers    map[string][]string `json:"publishers"` // sources by role, for other accounts
		Labels        map[string]string   `json:"labels"`
		Drift         string              `json:"drift"`
	}
	publishPolicySpec struct {
		Role    string   `json:"role"`
		Bus     string   `json:"bus"`
		Sources []string `json:"sources"`
		Drift   string   `json:"drift"`
	}
	queueSpec struct {
		FIFO   bool              `json:"fifo"`
		Labels map[string]string `json:"labels"`
		Drift  string            `json:"drift"`
	}
	connectionSpec struct {
		Header        string `json:"header"`
		Secret        string `json:"secret"`
		SecretVersion string `json:"secret_version"` // filled in when planning
	}
	apiDestinationSpec struct {
		URL          string `json:"url"`
		Connection   string `json:"connection"`
		MaxPerSecond int    `json:"max_per_second"`
	}
	deliveryRoleSpec struct {
		Port       string `json:"port"`
		Target     string `json:"target"`
		DeadLetter string `json:"dead_letter"`
		Drift      string `json:"drift"`
	}
	subscriberSpec struct {
		Bus        string            `json:"bus"`
		Source     string            `json:"source"`
		Types      []string          `json:"types"`
		Ordered    bool              `json:"ordered"`
		Attempts   int               `json:"attempts"`
		Port       string            `json:"port"`
		Target     string            `json:"target"` // an API destination's name or a queue's ARN
		Role       string            `json:"role"`
		DeadLetter string            `json:"dead_letter"`
		Transform  string            `json:"transform"`
		Labels     map[string]string `json:"labels"`
		Drift      string            `json:"drift"`
	}
)

// resource wraps a spec. The specs above hold nothing that JSON can't encode.
func resource(kind, name string, spec any) busker.Resource {
	raw, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	out := busker.Resource{Kind: kind, Name: name}
	if err := json.Unmarshal(raw, &out.Spec); err != nil {
		panic(err)
	}
	return out
}

// specOf reads a resource's spec back into its struct.
func specOf[T any](r busker.Resource) (T, error) {
	var out T
	raw, err := json.Marshal(r.Spec)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}
