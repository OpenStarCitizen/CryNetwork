#include "StdAfx.h"
#include "NetScheduler.h"
#include "Network.h"

#include <CryThreading/IJobManager.h>
#include <algorithm>
#include <climits>
#include <utility>

static StartupConfig::SAutoRegisterConfig<SSchedulerConfig> g_AutoRegConfigSSchedulerConfig;

SSchedulerConfig::SSchedulerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net", "scheduler", "Configuration for the Network Scheduler")
	, max_workers(this, "max_workers", INT_MAX)
	, parallel_for_granularity(this, "parallel_for_granularity", 16)
	, parallel_ReadSockets(this, "parallel_ReadSockets", true)
	, parallel_SendAcks(this, "parallel_SendAcks", true)
	, parallel_MessageCompletionCallbacks(this, "parallel_MessageCompletionCallbacks", true)
	, parallel_DecryptAndDecompress(this, "parallel_DecryptAndDecompress", true)
	, parallel_ProcessReceivedPackets(this, "parallel_ProcessReceivedPackets", false)
	, parallel_ProcessPotentialViewBindChanges(this, "parallel_ProcessPotentialViewBindChanges", true)
	, parallel_ProcessStarHashEntityUpdates(this, "parallel_ProcessStarHashEntityUpdates", true)
	, parallel_ViewSyncEntities(this, "parallel_ViewSyncEntities", true)
	, parallel_WriteMessages(this, "parallel_WriteMessages", true)
	, parallel_SendData(this, "parallel_SendData", true)
	, parallel_UpdateForceStreamedInEntities(this, "parallel_UpdateForceStreamedInEntities", true)
{
}

CNetScheduler::SSchedulerPhase::SSchedulerPhase(const char* name, const StartupConfig::SValue<bool>* pIsParallel)
	: m_name(name)
	, m_pIsParallel(pIsParallel)
	, m_profileHandleStart(gEnv->pCigProfile != nullptr ? gEnv->pCigProfile->FetchScopeHandle("Start %s", name) : EStringHandle())
	, m_profileHandleAwait(gEnv->pCigProfile != nullptr ? gEnv->pCigProfile->FetchScopeHandle("Await %s", name) : EStringHandle())
	, m_flushingQueueCounter(0)
{
}

CNetScheduler::CNetScheduler()
	: m_config(&gEnv->pStartupConfig->GetConfig<SSchedulerConfig>())
	, m_phases{
		{ "ReadSockets", &m_config->parallel_ReadSockets },
		{ "SendAcks", &m_config->parallel_SendAcks },
		{ "MessageCompletionCallbacks", &m_config->parallel_MessageCompletionCallbacks },
		{ "DecryptAndDecompress", &m_config->parallel_DecryptAndDecompress },
		{ "ProcessReceivedPackets", &m_config->parallel_ProcessReceivedPackets },
		{ "ProcessPotentialViewBindChanges", &m_config->parallel_ProcessPotentialViewBindChanges },
		{ "ProcessStarHashEntityUpdates", &m_config->parallel_ProcessStarHashEntityUpdates },
		{ "ViewSyncEntities", &m_config->parallel_ViewSyncEntities },
		{ "WriteMessages", &m_config->parallel_WriteMessages },
		{ "SendData", &m_config->parallel_SendData },
		{ "UpdateForceStreamedInEntities", &m_config->parallel_UpdateForceStreamedInEntities }
	}
{
	int32_t workerCount = gEnv->pJobManager->GetWorkerThreadCount();
	if (workerCount < 1)
	{
		workerCount = 1;
	}

	for (SSchedulerPhase& phase : m_phases)
	{
		phase.m_runningJobStates.resize(static_cast<size_t>(workerCount));
	}
}

CNetScheduler::~CNetScheduler()
{
	for (SSchedulerPhase& phase : m_phases)
	{
		for (SBackgroundWorkState& jobState : phase.m_runningJobStates)
		{
			if (jobState.m_pWorkItem != nullptr)
			{
				gEnv->pJobManager->WaitForBackgroundJob(jobState.m_pWorkItem, jobState.m_nSalt, "__cdecl CNetScheduler::~CNetScheduler(void)");
			}
		}
	}
}

size_t CNetScheduler::GetMaxWorkersForPhase(ESchedulerPhase phase) const
{
	const size_t phaseIdx = static_cast<size_t>(phase);
	if (phaseIdx >= static_cast<size_t>(ESchedulerPhase::NUM_PHASES))
	{
		CRY_ASSERT_MESSAGE(false, "phase < NUM_PHASES");
		return 0;
	}

	if (!m_phases[phaseIdx].m_pIsParallel->Get())
	{
		return 1;
	}

	const int32_t workerCount = gEnv->pJobManager->GetWorkerThreadCount();
	const int32_t configMax = m_config->max_workers.Get();
	return static_cast<size_t>(workerCount < configMax ? workerCount : configMax);
}

void CNetScheduler::QueueJob(ESchedulerPhase phase, CigFixedSizeFunction<64, 0, void()>&& job)
{
	const size_t phaseIdx = static_cast<size_t>(phase);
	if (phaseIdx >= static_cast<size_t>(ESchedulerPhase::NUM_PHASES))
	{
		CRY_ASSERT_MESSAGE(false, "phase < NUM_PHASES");
		return;
	}

	SSchedulerPhase& phaseState = m_phases[phaseIdx];
	const uint16_t queueIdx = static_cast<uint16_t>((phaseState.m_flushingQueueCounter - 1) & 1);
	SSchedulerPhase::SPhaseQueue& queue = phaseState.m_doubleBuffer[queueIdx];

	CryAutoLock<CIGCriticalSection> lock(
		queue.m_jobQueueLock,
		"void __cdecl CNetScheduler::QueueJob(enum CNetScheduler::ESchedulerPhase,class CigFixedSizeFunction<64,0,void __cdecl(void)> &&)",
		true);
	queue.m_jobQueue.emplace_back(std::move(job));
}

void CNetScheduler::QueueParallelFor(ESchedulerPhase phase, size_t numItems, CigFixedSizeFunction<32, 0, void(size_t, size_t)>&& subLoopFunctor)
{
	const size_t phaseIdx = static_cast<size_t>(phase);
	if (phaseIdx >= static_cast<size_t>(ESchedulerPhase::NUM_PHASES))
	{
		CRY_ASSERT_MESSAGE(false, "phase < NUM_PHASES");
		return;
	}

	if (numItems == 0)
	{
		return;
	}

	const size_t maxWorkers = GetMaxWorkersForPhase(phase);
	const int32_t configGranularity = m_config->parallel_for_granularity.Get();
	const size_t granularity = configGranularity > 1 ? static_cast<size_t>(configGranularity) : 1;
	const size_t minChunks = std::max<size_t>(1, numItems / granularity);
	const size_t batchCount = std::min(maxWorkers, minChunks);
	const size_t baseChunk = numItems / batchCount;
	const size_t remainder = numItems % batchCount;

	SSchedulerPhase& phaseState = m_phases[phaseIdx];
	const uint16_t queueIdx = static_cast<uint16_t>((phaseState.m_flushingQueueCounter - 1) & 1);
	SSchedulerPhase::SPhaseQueue& queue = phaseState.m_doubleBuffer[queueIdx];

	CryAutoLock<CIGCriticalSection> lock(
		queue.m_jobQueueLock,
		__FUNCSIG__,
		true);

	size_t startIndex = 0;
	for (size_t batchIndex = 0; batchIndex < batchCount; ++batchIndex)
	{
		const size_t endIndex = startIndex + baseChunk + (batchIndex < remainder ? 1 : 0);
		CigFixedSizeFunction<32, 0, void(size_t, size_t)> functorCopy = subLoopFunctor;
		queue.m_jobQueue.emplace_back(
			[functor = std::move(functorCopy), startIndex, endIndex]()
			{
				functor(startIndex, endIndex);
			});
		startIndex = endIndex;
	}
}

void CNetScheduler::AwaitPhase(ESchedulerPhase phase)
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

	const size_t phaseIdx = static_cast<size_t>(phase);
	if (phaseIdx >= static_cast<size_t>(ESchedulerPhase::NUM_PHASES))
	{
		CRY_ASSERT_MESSAGE(false, "phase < NUM_PHASES");
		return;
	}

	SSchedulerPhase& phaseState = m_phases[phaseIdx];
	CCigScopeProfiler scopeProfiler(phaseState.m_profileHandleAwait);

	for (SBackgroundWorkState& jobState : phaseState.m_runningJobStates)
	{
		if (jobState.m_pWorkItem != nullptr
			&& gEnv->pJobManager->IsBackgroundJobRunning(jobState.m_pWorkItem, jobState.m_nSalt)
			&& phaseState.m_pIsParallel->Get())
		{
			RunBackgroundJob(phase, false, nullptr, static_cast<uint16_t>(phaseState.m_flushingQueueCounter & 1));
		}

		if (jobState.m_pWorkItem != nullptr)
		{
			gEnv->pJobManager->WaitForBackgroundJob(
				jobState.m_pWorkItem,
				jobState.m_nSalt,
				"void __cdecl CNetScheduler::AwaitPhase(enum CNetScheduler::ESchedulerPhase)");
		}
	}
}

void CNetScheduler::StartPhase(ESchedulerPhase phase, bool bAllowBackgroundWhenSingleWorker)
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

	const size_t phaseIdx = static_cast<size_t>(phase);
	if (phaseIdx >= static_cast<size_t>(ESchedulerPhase::NUM_PHASES))
	{
		CRY_ASSERT_MESSAGE(false, "phase < NUM_PHASES");
		return;
	}

	AwaitPhase(phase);

	SSchedulerPhase& phaseState = m_phases[phaseIdx];
	const uint16_t queueIndex = static_cast<uint16_t>(++phaseState.m_flushingQueueCounter & 1);
	SSchedulerPhase::SPhaseQueue& queue = phaseState.m_doubleBuffer[queueIndex];

	queue.m_jobQueueLock.Lock(
		"void __cdecl CNetScheduler::StartPhase(enum CNetScheduler::ESchedulerPhase,const bool)",
		true);
	const size_t jobCount = queue.m_jobQueue.size();
	queue.m_jobQueueLock.Unlock();

	if (jobCount == 0)
	{
		return;
	}

	CCigScopeProfiler scopeProfiler(phaseState.m_profileHandleStart);
	const size_t workerCount = std::min(jobCount, GetMaxWorkersForPhase(phase));
	const bool bRunAsBackgroundJob = (workerCount > 1) || (bAllowBackgroundWhenSingleWorker && phaseState.m_pIsParallel->Get());

	for (size_t i = 0; i < workerCount; ++i)
	{
		CRY_ASSERT(i < phaseState.m_runningJobStates.size());
		RunBackgroundJob(phase, bRunAsBackgroundJob, &phaseState.m_runningJobStates[i], queueIndex);
	}
}

void CNetScheduler::BlockingRunPhase(ESchedulerPhase phase)
{
	StartPhase(phase, false);
	AwaitPhase(phase);
}

void CNetScheduler::RunBackgroundJob(
	ESchedulerPhase phase,
	bool bRunAsBackgroundJob,
	SBackgroundWorkState* pWaitState,
	uint16_t queueIndex)
{
	static SBackgroundJobRefillQueue* s_pRefillQueue = nullptr;
	if (s_pRefillQueue == nullptr)
	{
		gEnv->pJobManager->RegisterRefillQueue(&s_pRefillQueue);
	}

	SBackgroundJob job;
	job.pWaitState = pWaitState;
	job.eSubSystem = PROFILE_NETWORK;
	job.sJobName = m_phases[static_cast<size_t>(phase)].m_name.c_str();
	job.ePriority = static_cast<SBackgroundJob::Priority>(1);
	job.bRunAsBackgroundJob = bRunAsBackgroundJob;
	job.pFunctor =
		[this, phase, queueIndex]()
		{
			SSchedulerPhase::SPhaseQueue& queue = m_phases[static_cast<size_t>(phase)].m_doubleBuffer[queueIndex];
			while (true)
			{
				queue.m_jobQueueLock.Lock(
					__FUNCSIG__,
					true);
				if (queue.m_jobQueue.empty())
				{
					queue.m_jobQueueLock.Unlock();
					return;
				}

				CigFixedSizeFunction<64, 0, void()> workItem = std::move(queue.m_jobQueue.front());
				queue.m_jobQueue.pop_front();
				const bool bQueueNowEmpty = queue.m_jobQueue.empty();
				queue.m_jobQueueLock.Unlock();

				workItem();

				if (bQueueNowEmpty)
				{
					return;
				}
			}
		};

	gEnv->pJobManager->SubmitBackgroundWork(job, s_pRefillQueue);
}
