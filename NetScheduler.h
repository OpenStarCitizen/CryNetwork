#pragma once

#include <CryCore/Function/CigFixedSizeFunction.h>
#include <CryCore/StartupConfig/StartupConfig.h>
#include <CryString/CryString.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CryThreading/CigCriticalSection.h>
#include <EASTL/deque.h>
#include <cstddef>
#include <cstdint>
#include <vector>

struct SBackgroundWorkState;

struct SSchedulerConfig : public StartupConfig::IConfig
{
private:
	explicit SSchedulerConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<SSchedulerConfig>;

public:
	StartupConfig::SValue<int> max_workers;
	StartupConfig::SValue<int> parallel_for_granularity;
	StartupConfig::SValue<bool> parallel_ReadSockets;
	StartupConfig::SValue<bool> parallel_SendAcks;
	StartupConfig::SValue<bool> parallel_MessageCompletionCallbacks;
	StartupConfig::SValue<bool> parallel_DecryptAndDecompress;
	StartupConfig::SValue<bool> parallel_ProcessReceivedPackets;
	StartupConfig::SValue<bool> parallel_ProcessPotentialViewBindChanges;
	StartupConfig::SValue<bool> parallel_ProcessStarHashEntityUpdates;
	StartupConfig::SValue<bool> parallel_ViewSyncEntities;
	StartupConfig::SValue<bool> parallel_WriteMessages;
	StartupConfig::SValue<bool> parallel_SendData;
	StartupConfig::SValue<bool> parallel_UpdateForceStreamedInEntities;
};

class CNetScheduler
{
public:
	enum class ESchedulerPhase : uint8_t
	{
		ReadSockets = 0,
		SendAcks = 1,
		MessageCompletionCallbacks = 2,
		DecryptAndDecompress = 3,
		ProcessReceivedPackets = 4,
		ProcessPotentialViewBindChanges = 5,
		ProcessStarHashEntityUpdates = 6,
		ViewSyncEntities = 7,
		WriteMessages = 8,
		SendData = 9,
		UpdateForceStreamedInEntities = 10,
		NUM_PHASES = 11,
	};

	struct SSchedulerPhase
	{
		struct SPhaseQueue
		{
			CIGCriticalSection m_jobQueueLock;
			eastl::deque<CigFixedSizeFunction<64, 0, void()>, eastl::allocator, 512> m_jobQueue;
		};

		SSchedulerPhase(const char* name, const StartupConfig::SValue<bool>* pIsParallel);

		const CryStringT<char> m_name;
		const StartupConfig::SValue<bool>* m_pIsParallel;
		std::vector<SBackgroundWorkState> m_runningJobStates;
		SPhaseQueue m_doubleBuffer[2];
		const EStringHandle m_profileHandleStart;
		const EStringHandle m_profileHandleAwait;
		uint16_t m_flushingQueueCounter = 0;
	};

	CNetScheduler();
	~CNetScheduler();

	void QueueJob(ESchedulerPhase phase, CigFixedSizeFunction<64, 0, void()>&& job);
	void QueueParallelFor(ESchedulerPhase phase, size_t numItems, CigFixedSizeFunction<32, 0, void(size_t, size_t)>&& subLoopFunctor);
	void AwaitPhase(ESchedulerPhase phase);
	void BlockingRunPhase(ESchedulerPhase phase);

private:
	friend class CNetwork;

	size_t GetMaxWorkersForPhase(ESchedulerPhase phase) const;
	void StartPhase(ESchedulerPhase phase, bool bAllowBackgroundWhenSingleWorker);
	void RunBackgroundJob(ESchedulerPhase phase, bool bRunAsBackgroundJob, SBackgroundWorkState* pWaitState, uint16_t queueIndex);

	const SSchedulerConfig* m_config;
	SSchedulerPhase m_phases[static_cast<size_t>(ESchedulerPhase::NUM_PHASES)];
};
