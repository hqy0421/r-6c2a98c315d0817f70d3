package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"metricferry/identity"
	"metricferry/sampler"
)

type ReplayAction struct {
	Sequence uint64            `json:"sequence"`
	Type     sampler.FrameType `json:"type"`
	State    string            `json:"state"`
	Subject  string            `json:"subject"`
	Reason   string            `json:"reason,omitempty"`
}
type ReplayPlan struct {
	CheckpointSequence uint64         `json:"checkpoint_sequence"`
	Frames             int            `json:"frames"`
	Apply              int            `json:"apply"`
	Skip               int            `json:"skip"`
	Quarantine         int            `json:"quarantine"`
	Actions            []ReplayAction `json:"actions"`
}

func PlanReplay(frames []sampler.Frame, checkpointSequence uint64, registry *identity.Registry) ReplayPlan {
	plan := ReplayPlan{CheckpointSequence: checkpointSequence, Frames: len(frames)}
	copyFrames := append([]sampler.Frame(nil), frames...)
	sort.Slice(copyFrames, func(i, j int) bool { return copyFrames[i].Sequence < copyFrames[j].Sequence })
	last := checkpointSequence
	for _, frame := range copyFrames {
		action := ReplayAction{Sequence: frame.Sequence, Type: frame.Type}
		switch {
		case frame.Sequence <= checkpointSequence:
			action.State = "skip"
			action.Reason = "frame is at or behind checkpoint"
			plan.Skip++
		case frame.Sequence != last+1:
			action.State = "quarantine"
			action.Reason = fmt.Sprintf("expected sequence %d", last+1)
			plan.Quarantine++
		default:
			action.State = "apply"
			plan.Apply++
			last = frame.Sequence
		}
		if action.State == "apply" {
			switch frame.Type {
			case sampler.FrameIdentity:
				var in identity.Instance
				if err := json.Unmarshal(frame.Payload, &in); err != nil {
					action.State = "quarantine"
					action.Reason = err.Error()
					plan.Apply--
					plan.Quarantine++
				} else {
					action.Subject = in.Key.String()
				}
			case sampler.FrameSample:
				var sample sampler.Sample
				if err := json.Unmarshal(frame.Payload, &sample); err != nil {
					action.State = "quarantine"
					action.Reason = err.Error()
					plan.Apply--
					plan.Quarantine++
				} else {
					action.Subject = sample.ID()
					if registry != nil {
						registered, ok := registry.Get(sample.Instance)
						switch {
						case !ok:
							action.State = "quarantine"
							action.Reason = "sample instance is absent from identity state"
							plan.Apply--
							plan.Quarantine++
						case registered.Workload.PodUID != sample.Workload.PodUID || registered.Workload.ControllerUID != sample.Workload.ControllerUID:
							action.State = "quarantine"
							action.Reason = "sample workload uid no longer matches its registered generation"
							plan.Apply--
							plan.Quarantine++
						}
					}
				}
			case sampler.FrameClock:
				var anchor sampler.ClockAnchor
				if err := json.Unmarshal(frame.Payload, &anchor); err != nil {
					action.State = "quarantine"
					action.Reason = err.Error()
					plan.Apply--
					plan.Quarantine++
				} else {
					action.Subject = fmt.Sprintf("%s/%d", anchor.Node, anchor.Epoch)
				}
			case sampler.FrameCheckpoint:
				action.Subject = "checkpoint-marker"
			default:
				action.State = "quarantine"
				action.Reason = "unknown frame type"
				plan.Apply--
				plan.Quarantine++
			}
		}
		plan.Actions = append(plan.Actions, action)
	}
	return plan
}

func (p ReplayPlan) Validate() error {
	if p.Frames != len(p.Actions) {
		return errors.New("replay action count differs from frame count")
	}
	if p.Apply+p.Skip+p.Quarantine != p.Frames {
		return errors.New("replay classifications do not cover all frames")
	}
	var prior uint64
	for _, action := range p.Actions {
		if prior != 0 && action.Sequence < prior {
			return errors.New("replay actions are not ordered")
		}
		prior = action.Sequence
	}
	return nil
}
