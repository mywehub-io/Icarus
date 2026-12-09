// Package jobs creates Iris jobs and publishes their updates.
//
// A Coordinator creates a job and takes its resource lease in one Iris call
// (CreateJobWithLease), then publishes the job's later updates (running, progress, terminal) as
// JobUpdateMessage JSON on the JetStream jobs subject. It fails open by default: when Iris cannot
// be reached the work goes ahead without a job, unless the caller asks to fail closed. The
// library never creates or updates the JOBS stream; Iris owns it.
//
// With Options.Passports set and enabled, the coordinator runs jobs under passports: Begin sends
// Iris the person's request passport, Renew sends the job's passport, and JobPassport and
// OutgoingContext give the job's work its passport. Every job then fails closed, because with no
// job there is no job passport to do the work with. Without it every Iris call carries the
// service's own token, as before.
//
// The Iris wire messages live in package iriswire, a copy of the Iris messages under a separate
// proto package, so a service can use this package beside its own generated Iris code.
package jobs

import "strconv"

// The jobs update contract, copied from Icarus's pkg/jobs so the platform packages import nothing
// else from Icarus. Tests pin every value.
const (
	ContractVersion = "v1"

	UpdateTypeStatusChanged = "job.status_changed"
	UpdateTypeProgress      = "job.progress"
	UpdateTypeDataPatched   = "job.data_patched"

	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusCanceled  = "canceled"
)

// Update sequence numbers. Iris created the job at seq 1, so the first update is running at
// SeqRunning, progress counts up from SeqProgressStart, and every terminal update uses
// TerminalSeq so it always sorts last.
const (
	SeqRunning       uint64 = 2
	SeqProgressStart uint64 = 3
	TerminalSeq      uint64 = 1 << 31
)

// MessageID is the JetStream deduplication key of an update: {job_id}:{seq}.
func MessageID(jobID string, seq uint64) string {
	return jobID + ":" + strconv.FormatUint(seq, 10)
}
