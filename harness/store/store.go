// Package store exposes the session repositories, writer admission and cached projections.
package store

import (
	"github.com/lamp-agent/lampos/harness/store/admission"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/memstore"
	"github.com/lamp-agent/lampos/harness/store/pgstore"
)

type (
	AppliedSteer                  = contracts.AppliedSteer
	DrillToolRecorder             = contracts.DrillToolRecorder
	ExternalIngress               = contracts.ExternalIngress
	ExternalMessage               = contracts.ExternalMessage
	HarvestDocumentState          = contracts.HarvestDocumentState
	HistoryPage                   = contracts.HistoryPage
	InboxApproval                 = contracts.InboxApproval
	IngressReceipt                = contracts.IngressReceipt
	InnerCall                     = contracts.InnerCall
	InnerCallResult               = contracts.InnerCallResult
	InnerCallStore                = contracts.InnerCallStore
	Interaction                   = contracts.Interaction
	InteractionDecision           = contracts.InteractionDecision
	InteractionStore              = contracts.InteractionStore
	LineageStore                  = contracts.LineageStore
	MediaJob                      = contracts.MediaJob
	MediaJobStore                 = contracts.MediaJobStore
	Memory                        = memstore.Memory
	MemoryAdmission               = admission.MemoryAdmission
	MemoryCoreBlock               = contracts.MemoryCoreBlock
	MemoryGenerationReader        = contracts.MemoryGenerationReader
	MemoryGraphEdge               = contracts.MemoryGraphEdge
	MemoryGraphEntity             = contracts.MemoryGraphEntity
	MemoryRankCache               = contracts.MemoryRankCache
	MissionDiff                   = contracts.MissionDiff
	MissionHands                  = contracts.MissionHands
	MissionInbox                  = contracts.MissionInbox
	MissionMember                 = contracts.MissionMember
	MissionProgress               = contracts.MissionProgress
	MissionQuery                  = contracts.MissionQuery
	MissionReader                 = contracts.MissionReader
	MissionRun                    = contracts.MissionRun
	MissionSnapshot               = contracts.MissionSnapshot
	MissionSwarm                  = contracts.MissionSwarm
	MutationStore                 = contracts.MutationStore
	NegativeFeedbackStore         = contracts.NegativeFeedbackStore
	Postgres                      = pgstore.Postgres
	PostgresAdmission             = admission.PostgresAdmission
	PostgresFenceAdmission        = admission.PostgresFenceAdmission
	ProactiveInboxStore           = contracts.ProactiveInboxStore
	InboxMetricsStore             = contracts.InboxMetricsStore
	Question                      = contracts.Question
	QuestionOption                = contracts.QuestionOption
	QueueItem                     = contracts.QueueItem
	QueuePatch                    = contracts.QueuePatch
	ReasonedNegativeFeedbackStore = contracts.ReasonedNegativeFeedbackStore
	Repository                    = contracts.Repository
	Run                           = contracts.Run
	RunEvent                      = contracts.RunEvent
	RunStatus                     = contracts.RunStatus
	RunStep                       = contracts.RunStep
	RunStore                      = contracts.RunStore
	RunTraceStore                 = contracts.RunTraceStore
	RunTraceTreeStore             = contracts.RunTraceTreeStore
	RunUsageStore                 = contracts.RunUsageStore
	RunWatermark                  = contracts.RunWatermark
	SessionWriteAdmission         = contracts.SessionWriteAdmission
	SteerItem                     = contracts.SteerItem
	StudioMemoryRecord            = contracts.StudioMemoryRecord
	StudioFilter                  = contracts.StudioFilter
	SwarmBudgetStore              = contracts.SwarmBudgetStore
	SwarmBudgetWork               = contracts.SwarmBudgetWork
	SwarmChild                    = contracts.SwarmChild
	SwarmMemberTiming             = contracts.SwarmMemberTiming
	SwarmObservation              = contracts.SwarmObservation
	SwarmRequest                  = contracts.SwarmRequest
	SwarmStore                    = contracts.SwarmStore
	SwarmTiming                   = contracts.SwarmTiming
	TaintStore                    = contracts.TaintStore
	TaskJournal                   = contracts.TaskJournal
	TaskJournalQuery              = contracts.TaskJournalQuery
	TaskWindow                    = contracts.TaskWindow
	TimelinePointReader           = contracts.TimelinePointReader
	ToolDispatchIntent            = contracts.ToolDispatchIntent
	TraceLink                     = contracts.TraceLink
	TurnQueueStore                = contracts.TurnQueueStore
	WorkbenchHistoryStore         = contracts.WorkbenchHistoryStore
)

const (
	Approve                     = contracts.Approve
	DefaultMaxCrashTakeovers    = contracts.DefaultMaxCrashTakeovers
	DefaultSessionWriteFenceTTL = admission.DefaultSessionWriteFenceTTL
	IngestOnly                  = contracts.IngestOnly
	InteractionAsk              = contracts.InteractionAsk
	InteractionHITL             = contracts.InteractionHITL
	KindMemoryWeave             = contracts.KindMemoryWeave
	KindTurn                    = contracts.KindTurn
	MaxDrillCheckpointBytes     = contracts.MaxDrillCheckpointBytes
	MaxPageSize                 = contracts.MaxPageSize
	MaxRunCheckpointVersion     = contracts.MaxRunCheckpointVersion
	MemorySearchLimit           = contracts.MemorySearchLimit
	MissionPageSize             = contracts.MissionPageSize
	ModifyAndApprove            = contracts.ModifyAndApprove
	OriginMemoryWeave           = contracts.OriginMemoryWeave
	OriginProactiveCron         = contracts.OriginProactiveCron
	OriginProactiveEventBatch   = contracts.OriginProactiveEventBatch
	OriginUserTurn              = contracts.OriginUserTurn
	Reject                      = contracts.Reject
	Respond                     = contracts.Respond
	RunCanceled                 = contracts.RunCanceled
	RunCompleted                = contracts.RunCompleted
	RunCompletedSuppressed      = contracts.RunCompletedSuppressed
	RunFailed                   = contracts.RunFailed
	RunQuarantined              = contracts.RunQuarantined
	RunQueued                   = contracts.RunQueued
	RunRunning                  = contracts.RunRunning
	RunWaitingApproval          = contracts.RunWaitingApproval
	RunWaitingRemoteJob         = contracts.RunWaitingRemoteJob
	RunWaitingSubagents         = contracts.RunWaitingSubagents
	RunWaitingTimer             = contracts.RunWaitingTimer
	RunWaitingUserInput         = contracts.RunWaitingUserInput
	TriggerRun                  = contracts.TriggerRun
	UncertainSideEffect         = contracts.UncertainSideEffect
)

var (
	ErrFallbackLimited      = contracts.ErrFallbackLimited
	ErrNotFound             = contracts.ErrNotFound
	ErrSessionWriteCapacity = contracts.ErrSessionWriteCapacity
	ErrSessionWriteLost     = contracts.ErrSessionWriteLost
	ErrStaleLeaseFence      = contracts.ErrStaleLeaseFence
)
