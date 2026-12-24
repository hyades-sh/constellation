# Deferred capacity work

**Current priority** — [ARCHES decision integration](ARCHES.md). The CPU estimator is frozen for this phase. The following three items are deferred. They do not block an Observe-only CPU recommendation. Keep the customer workflow to one Consumer YAML after operator installation, with no synthetic traffic, payload inspection or mandatory application changes.

## 1. Automatic GPU capacity in the agent

**Today.** With `exclusiveJetsonGPU: true`, the profiler can measure GPU busy time. The agent disables CPU placement transfer. [ForecastGPU](../internal/capacity/gpu.go) is a separate finite-batch predictor. The Whisper experiment used worker IDs and completion timing from existing results. The 2.09% error belongs to that driver. Neither generic Redis ACKs nor total GPU busy time alone identify per-device completion rates.

**Next work.** Define what can be inferred from host counters and group ACKs without reading messages or result payloads. Start with one serial worker per exclusive GPU. Keep aggregate capacity when attribution is ambiguous. Separate sustained jobs/s from time to finish a finite batch. Invalidate incompatible history after device, workload revision or batch changes.

**Done when** a standard Consumer can report a GPU estimate with source and uncertainty or an explicit reason for missing data. Compare pre-load estimates on unseen rounds with the last layout rate. Include changing clip lengths and report coverage. Never silently substitute CPU execution if CUDA fails.

## 2. Cold start on unseen placements

**Today.** The observer keeps CPU, Redis and path histories. Pooled CPU and a previous path can help on an unfamiliar layout. A missing host, new Redis instance or changed quota can leave no compatible prediction. The ten-switch headline results excluded training visits to both layouts.

**Next work.** Separate a new application, a new worker node, a new combination of known nodes and a moved Redis instance. Label direct measurements, transferred estimates, fallback and unknown. Check whether hardware-only probes help before requesting application samples. Do not assume equal instructions per cycle or that a single-core clock curve captures co-located Redis load.

**Done when** first-visit predictions are logged before target load, missing predictions count toward coverage and fallback cannot replace confirmed observations. Score first visits separately from revisits. Include the A-host dynamic-clock misranking and report regret in messages/s.

## 3. Generalization across customer workloads

**Today.** TestApp exercises CPU work. Orders tested transfer of the Redis quota cost curve. Whisper exercised a separate GPU predictor on fixed synthetic audio. These are different experiments. They do not establish that the same automatic estimator works across applications.

**Next work.** Freeze code and policy before validation. Use ordinary Stream metrics and an unmodified workload with a different processing or Redis command mix. Record queue semantics, hardware, software versions, limits and load. Vary placement order and Redis host across independent runs. Keep training and scoring separate. Compare against the last visit, the local rule and a count-based baseline where appropriate.

**Done when** results include aggregate and marginal errors, decision accuracy, variability, missing forecasts and negative cases. Distinguish application transfer from per-application online learning. Closed-loop SLO and resource claims require a separate controller evaluation.

## Evidence to retain

- The shared clock, Redis CPU plateau, off-CPU gap and per-worker attribution remain incompletely explained.
- [Capacity handoff](CAPACITY.md) gives the measured baselines and source files.
- The optional hardware tools are separate from routine passive learning. No return to the deleted offline calibration command is planned.
