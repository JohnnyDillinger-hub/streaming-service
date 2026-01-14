package workerapi

import (
	"local-streaming/internal/common"
	"local-streaming/internal/metrics"
)

// InstrumentRunner wraps a JobRunner with basic Prometheus-style metrics.
type InstrumentRunner struct {
	Next        JobRunner
	Engine      common.Engine
	JobsRunning *metrics.GaugeVec
	JobsStarted *metrics.CounterVec
	JobsStopped *metrics.CounterVec
	JobsErrors  *metrics.CounterVec
}

func (i *InstrumentRunner) Start(req common.JobStartRequest) (common.JobInfo, error) {
	if i.JobsStarted != nil {
		i.JobsStarted.Inc(map[string]string{"engine": string(i.Engine)})
	}
	info, err := i.Next.Start(req)
	if err != nil {
		if i.JobsErrors != nil {
			i.JobsErrors.Inc(map[string]string{"op": "start"})
		}
		return info, err
	}
	if i.JobsRunning != nil {
		if items, e := i.Next.List(); e == nil {
			i.JobsRunning.Set(map[string]string{"engine": string(i.Engine)}, int64(len(items)))
		}
	}
	return info, nil
}

func (i *InstrumentRunner) Stop(jobID string) (common.JobInfo, error) {
	if i.JobsStopped != nil {
		i.JobsStopped.Inc(map[string]string{"engine": string(i.Engine)})
	}
	info, err := i.Next.Stop(jobID)
	if err != nil {
		if i.JobsErrors != nil {
			i.JobsErrors.Inc(map[string]string{"op": "stop"})
		}
		return info, err
	}
	if i.JobsRunning != nil {
		if items, e := i.Next.List(); e == nil {
			i.JobsRunning.Set(map[string]string{"engine": string(i.Engine)}, int64(len(items)))
		}
	}
	return info, nil
}

func (i *InstrumentRunner) Get(jobID string) (common.JobInfo, error) { return i.Next.Get(jobID) }
func (i *InstrumentRunner) List() ([]common.JobInfo, error)          { return i.Next.List() }
