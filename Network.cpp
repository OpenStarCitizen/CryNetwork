#include "StdAfx.h"
#include "Network.h"
#include "Replication/Services/EditorService.h"
#include "Gateway/AntiCheat.h"
#include "Gateway/ConnectionIdManager.h"
#include "Gateway/NetNub.h"
#include "Replication/ReplicationLayer.h"
#include "Replication/ReplicationMessageQueue.h"
#include "Socket/Hostname.h"

#include <CryCore/Containers/CIGThreadSafeContainer.h>
#include <CryCore/Memory/MemoryDisplay.h>
#include <CryCore/StartupConfig/EngineConfigServerMesh.h>
#include <CryCore/String/CryStringUtils.h>
#include <CryNetwork/DisconnectionErrorInfo.h>
#include <CryNetwork/IShardSupervisorService.h>
#include <CrySystem/ICIGServices.h>
#include <CrySystem/ICmdLine.h>
#include <CrySystem/IJobManager.h>
#include <CrySystem/SaveManager/ISaveManager.h>
#include <CryThreading/InterlockedLinkedList.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <thread>
#include <utility>
#include <vector>
#include <winsock2.h>

namespace
{
	struct CMessagePool
	{
		CMessagePool()
			: m_storage(0x20000000u, cig::static_string(""), static_cast<size_t>(-1))
		{
			InitializeSListHead(reinterpret_cast<PSLIST_HEADER>(&m_freeList));
		}

		SInterlockedLinkedListHeader m_freeList;
		CIGThreadSafeContainer m_storage;
	};

	CMessagePool g_MessagePool;

	template <typename T>
	struct SSharedSerializedBufferAlloc
	{
		using value_type = T;

		SSharedSerializedBufferAlloc() = default;

		template <typename U>
		SSharedSerializedBufferAlloc(const SSharedSerializedBufferAlloc<U>&) noexcept
		{
		}

		T* allocate(size_t n)
		{
			const size_t totalBytes = n * sizeof(T);
			void* pSlot = InterlockedPopEntrySList(reinterpret_cast<PSLIST_HEADER>(&g_MessagePool.m_freeList));
			if (pSlot == nullptr)
			{
				pSlot = g_MessagePool.m_storage.PushBack(totalBytes, nullptr, cig::os::memory::ECommitFlags::DoNotVerifyCommitRange);
			}
			return static_cast<T*>(pSlot);
		}

		void deallocate(T* p, size_t) noexcept
		{
			if (p != nullptr)
			{
				InterlockedPushEntrySList(reinterpret_cast<PSLIST_HEADER>(&g_MessagePool.m_freeList), reinterpret_cast<PSLIST_ENTRY>(p));
			}
		}
	};

	StartupConfig::SAutoRegisterConfig<SNetworkDisplayConfig> g_AutoRegConfigSNetworkDisplayConfig;
	EStringHandle s_profileHandlesSync[2];

	bool ContainsCaseInsensitive(const char* szHaystack, const char* szNeedle)
	{
		if (szHaystack == nullptr || szNeedle == nullptr)
		{
			return false;
		}
		const size_t haystackLen = std::strlen(szHaystack);
		const size_t needleLen = std::strlen(szNeedle);
		if (needleLen > haystackLen)
		{
			return false;
		}
		const size_t maxOffset = haystackLen - needleLen;
		for (size_t offset = 0; offset <= maxOffset; ++offset)
		{
			if (_strnicmp(szHaystack + offset, szNeedle, needleLen) == 0)
			{
				return true;
			}
		}
		return false;
	}

	void StripInvalidBatchIds(std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchIds)
	{
		batchIds.erase(
			std::remove(batchIds.begin(), batchIds.end(), static_cast<JobManager::EBatchID>(-1)),
			batchIds.end());
	}
}

SNetworkDisplayConfig::SNetworkDisplayConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net", "display", "Network display settings")
	, memory_unit_bytes(this, "memory_unit_bytes", false)
	, memory_prefix_iec(this, "memory_prefix_iec", false)
{
}

alignas(64) uint8_t g_networkPlacementStorage[sizeof(CNetwork)]{};
CNetwork* CNetwork::s_pThis = nullptr;
uint32_t CNetwork::s_threadId = 0;

CNetwork::CNetwork()
	: m_intQueue("internal")
	, m_timer([this]()
	{
		if (CryGetCurrentThreadId() != CNetwork::s_threadId)
		{
			m_socketManager.WakeUp();
		}
	})
	, m_packetMetrics(m_timer)
	, m_replicationLayerAssignmentAndDeletionQueue("network.replicationLayerAssignmentAndDeletionQueue")
	, m_netTraceContext(false, CGeneralTraceContext::eTLT_Network, nullptr)
{
	m_gameVersion.m_gameVersion = 0;
	m_gameVersion.m_dataCoreCRC = 0;
	m_gameVersion.m_classRegistryCRC = 0;
	m_gameVersion.m_entityArchetypesCRC = 0;
	m_gameVersion.m_componentRegistryCRC = 0;
	m_gameVersion.m_objectContainersCRC = 0;
	m_gameVersion.m_versionIdentifier = "INVALID";

	CRY_ASSERT(!s_pThis);
	s_pThis = this;

	m_netTraceContext.m_scopePrefixString = "[NetTrace]";
	CryStackStringT<char, 512> traceLogFileName;
	if (gEnv != nullptr && gEnv->pLog != nullptr)
	{
		gEnv->pLog->GenerateDebugLogFileName(traceLogFileName, "NetTraceLog", "log");
	}
	m_netTraceContext.SetLogFile(traceLogFileName.c_str());

	if (gEnv != nullptr && gEnv->pCigProfile != nullptr)
	{
		s_profileHandlesSync[0] = gEnv->pCigProfile->FetchScopeHandle("%s(%s)", "CNetwork::SyncWithGame", "eNGS_FrameStart");
		s_profileHandlesSync[1] = gEnv->pCigProfile->FetchScopeHandle("%s(%s)", "CNetwork::SyncWithGame", "eNGS_FrameEnd");
	}

	if (gEnv != nullptr && gEnv->pStartupConfig != nullptr)
	{
		const SEngineConfigServerMesh& serverMeshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();
		if (gEnv->bDedicated && serverMeshConfig.mode == 0)
		{
			m_pAntiCheatServer = std::make_unique<CAntiCheatServer>();
		}
	}

	if (gEnv != nullptr && gEnv->bEditor)
	{
		m_pEditorService = std::make_unique<CEditorService>();
	}
}

CNetwork::~CNetwork()
{
	m_pEditorService.reset();

	Shutdown();
	CRY_ASSERT_MESSAGE(CryGetCurrentThreadId() != CNetwork::s_threadId, "The network thread can't join itself");
	while (m_threadJoinLock.Locked.test_and_set(std::memory_order_acquire))
	{
		std::this_thread::yield();
	}

	CRY_ASSERT(m_pReplicationLayer_External == nullptr);
	CRY_ASSERT(m_pReplicationLayer_Internal == nullptr);

	WSACleanup();

	CRY_ASSERT(s_pThis == this);
	s_pThis = nullptr;
}

void CNetwork::Shutdown()
{
	if (m_threadQuit.exchange(1, std::memory_order_acq_rel) == 0)
	{
		if (CryGetCurrentThreadId() != CNetwork::s_threadId)
		{
			m_socketManager.WakeUp();
		}
	}
}

bool CNetwork::Init()
{
	if (gEnv->bDedicated)
	{
		CryGUID nodeGuid;
		gEnv->pSystem->GenerateUUID(nodeGuid);
		m_localNetworkNodeId.m_val.hipart = nodeGuid.hipart | 0x8000000000000000ULL;
		m_localNetworkNodeId.m_val.lopart = nodeGuid.lopart;

		if (gEnv->pCIGServices != nullptr)
		{
			if (ICIGServicesInternal* pInternal = gEnv->pCIGServices->GetInternal())
			{
				if (IShardSupervisorService* pSupervisor = pInternal->GetShardSupervisorService())
				{
					pSupervisor->SetLocalNetworkNodeId(m_localNetworkNodeId);
					pSupervisor->ConnectToDiffusionServices();
				}
			}
		}
	}

	WSADATA wsaData{};
	if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0)
	{
		return false;
	}
	if (wsaData.wVersion != MAKEWORD(2, 2))
	{
		WSACleanup();
		return false;
	}

	if (!m_socketManager.Init())
	{
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ ETraceTag::Team_Network, ETraceTag::Network },
			"Socket Manager Init Failed",
			"Failed to initialize the socket manager");
		return false;
	}

	InitInternetSimulator();

	m_pMessenger = std::make_unique<CNetMessenger>();
	m_pNub = std::make_unique<CNetNub>(m_timer);

	SThreadDescription threadDesc;
	threadDesc.sName = "Network";
	threadDesc.nProfileImportance = EProfileImportance::NetworkThread;
	threadDesc.nStackSize = 196608;
	threadDesc.eThreadPriority = THREAD_PRIORITY_HIGHEST;
	cigSpawnThread(threadDesc, &CNetwork::ThreadLoop, this);

	return true;
}

void CNetwork::InitInternetSimulator()
{
	ICmdLine* pCmdLine = gEnv->pSystem->GetICmdLine();
	if (pCmdLine == nullptr)
	{
		return;
	}

	if (const ICmdLineArg* pLoadProfilesArg = pCmdLine->FindArg(eCLAT_Pre, "net_sim_loadprofiles", false))
	{
		const char* szValue = pLoadProfilesArg->GetValue();
		CryLogAlways("[CNetwork::InitInternetSimulator] setting 'net_sim_loadprofiles' to: %s", szValue);
		if (CNetCVars::Get().net_sim_loadprofiles != nullptr)
		{
			CNetCVars::Get().net_sim_loadprofiles->Set(szValue);
		}
	}

	if (const ICmdLineArg* pRecvArg = pCmdLine->FindArg(eCLAT_Pre, "net_sim_recv", false))
	{
		const char* szValue = pRecvArg->GetValue();
		CryLogAlways("[CNetwork::InitInternetSimulator] setting 'net_sim_recv' to: %s", szValue);
		if (CNetCVars::Get().net_sim_recv != nullptr)
		{
			CNetCVars::Get().net_sim_recv->Set(szValue);
		}
	}

	if (const ICmdLineArg* pSendArg = pCmdLine->FindArg(eCLAT_Pre, "net_sim_send", false))
	{
		const char* szValue = pSendArg->GetValue();
		CryLogAlways("[CNetwork::InitInternetSimulator] setting 'net_sim_send' to: %s", szValue);
		if (CNetCVars::Get().net_sim_send != nullptr)
		{
			CNetCVars::Get().net_sim_send->Set(szValue);
		}
	}
}

uint16_t CNetwork::GetDefaultServerPort() const
{
	return static_cast<uint16_t>(CNetCVars::Get().net_default_socket_port_server);
}

uint16_t CNetwork::GetDefaultClientPort() const
{
	return static_cast<uint16_t>(CNetCVars::Get().net_default_socket_port_client);
}

uint16_t CNetwork::GetDefaultServicePort() const
{
	return static_cast<uint16_t>(CNetCVars::Get().net_default_socket_port_service);
}

uint16_t CNetwork::GetServerBindPort() const
{
	return m_pNub->GetServerBindPort();
}

uint16_t CNetwork::GetServiceBindPort() const
{
	return m_pNub->GetServiceBindPort();
}

std::map<uint16_t, unsigned int, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, unsigned int>>> CNetwork::GetServicePortUsage() const
{
	std::map<uint16_t, unsigned int, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, unsigned int>>> usage;
	if (m_pNub != nullptr)
	{
		m_pNub->GetTrustedPortUsage(usage);
	}
	return usage;
}

std::map<uint16_t, unsigned int, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, unsigned int>>> CNetwork::GetGameClientPortUsage() const
{
	std::map<uint16_t, unsigned int, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, unsigned int>>> usage;
	if (m_pNub != nullptr)
	{
		m_pNub->GetUntrustedPortUsage(usage);
	}
	return usage;
}

INetNub_Deprecated* CNetwork::CreateNub(IGameNub_Deprecated* pGameServerNub, IGameNub_Deprecated* pGameClientNub)
{
	if ((pGameServerNub != nullptr && !pGameServerNub->IsServerNub())
		|| (pGameClientNub != nullptr && pGameClientNub->IsServerNub()))
	{
		CRY_ASSERT_MESSAGE(false, "Game nub pointer arguments are the wrong type or the wrong way round");
		return nullptr;
	}

	if (m_pMessenger != nullptr)
	{
		uint32_t mapHash = 0;
		m_pMessenger->m_bRegAllowed.store(false, std::memory_order_relaxed);
		for (const std::pair<const uint32_t, INetMessenger::IHandlerBase*>& entry : m_pMessenger->m_handlerMap)
		{
			mapHash ^= entry.first;
		}
		m_pMessenger->m_messageMapHash = mapHash;
	}

	if (m_pNub != nullptr)
	{
		m_pNub->SetGameNubs(pGameServerNub, pGameClientNub);
	}
	return m_pNub.get();
}

SNetworkNodeId CNetwork::GetLocalNetworkNodeId() const
{
	return m_localNetworkNodeId;
}

SNetworkNodeId CNetwork::GetLocalClientNetworkNodeId() const
{
	return m_localClientNetworkNodeId;
}

void CNetwork::SetLocalClientNetworkNodeId(SNetworkNodeId localClientNetworkNodeId)
{
	if (!gEnv->bClient)
	{
		return;
	}

	m_localClientNetworkNodeId = localClientNetworkNodeId;
	if (gEnv->bServer)
	{
		CryGUID nodeGuid;
		gEnv->pSystem->GenerateUUID(nodeGuid);
		m_localNetworkNodeId.m_val.hipart = nodeGuid.hipart | 0x8000000000000000ULL;
		m_localNetworkNodeId.m_val.lopart = nodeGuid.lopart;
	}
	else
	{
		m_localNetworkNodeId = localClientNetworkNodeId;
	}
}

EntityId CNetwork::GetLocalClientPlayerId() const
{
	return m_localClientPlayerId;
}

void CNetwork::SetLocalClientPlayerId(EntityId localClientPlayerId)
{
	if (gEnv->bClient)
	{
		m_localClientPlayerId = localClientPlayerId;
	}
}

CAntiCheatClient* CNetwork::GetAntiCheatClient()
{
	if (m_pAntiCheatClient != nullptr || !gEnv->bClient)
	{
		return m_pAntiCheatClient.get();
	}

	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(m_antiCheatClientLock, fn, true);
	if (m_pAntiCheatClient == nullptr)
	{
		m_pAntiCheatClient = std::make_unique<CAntiCheatClient>();
	}
	return m_pAntiCheatClient.get();
}

CAntiCheatClient* CNetwork::GetAntiCheatClient_Internal()
{
	return m_pAntiCheatClient.get();
}

CAntiCheatServer* CNetwork::GetAntiCheatServer()
{
	return m_pAntiCheatServer.get();
}

void CNetwork::SetGameVersion(const SGameHashValues& gameVersion)
{
	m_gameVersion = gameVersion;
	CIG_TRACE_LOG(
		eSeverity_Info,
		{ ETraceTag::Team_Network, ETraceTag::Initialization },
		"Game Version",
		"Game Version Identifier: $$. GameVersion: $$. DataCore: $$, ClassRegistry: $$, Archetypes: $$, Components: $$, OC: $$",
		cigTraceFld_text<cigTraceFldDef_VersionString>(gameVersion.m_versionIdentifier.c_str()),
		gameVersion.m_gameVersion,
		gameVersion.m_dataCoreCRC,
		gameVersion.m_classRegistryCRC,
		gameVersion.m_entityArchetypesCRC,
		gameVersion.m_componentRegistryCRC,
		gameVersion.m_objectContainersCRC);
}

SGameHashValues CNetwork::GetGameVersion() const
{
	if (gEnv != nullptr && gEnv->pEntitySystem != nullptr)
	{
		return gEnv->pEntitySystem->GetGameHashValues();
	}
	return m_gameVersion;
}

cig::SMemoryDisplayFormat CNetwork::MemoryDisplayFormat(double rawValue, cig::EMemoryDisplayUnit rawUnit) const
{
	const SNetworkDisplayConfig& displayCfg = gEnv->pStartupConfig->GetConfig<SNetworkDisplayConfig>();
	const cig::EMemoryDisplayPrefixType prefixType = displayCfg.memory_prefix_iec.GetValue() ? cig::EMemoryDisplayPrefixType::IEC : cig::EMemoryDisplayPrefixType::SI;
	const cig::EMemoryDisplayUnit displayUnit = displayCfg.memory_unit_bytes.GetValue() ? cig::EMemoryDisplayUnit::Bytes : cig::EMemoryDisplayUnit::Bits;
	return cig::MemoryDisplayGetFormat(rawValue, rawUnit, prefixType, displayUnit);
}

void CNetwork::CreateReplicationLayer(IGameContext* pGameContext, unsigned int flags)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(cigIsMainThread());

	std::shared_ptr<CReplicationLayer> pOldReplicationLayer = std::move(m_pReplicationLayer_External);
	std::shared_ptr<CReplicationLayer> pNewReplicationLayer = std::make_shared<CReplicationLayer>(pGameContext, flags);
	m_pReplicationLayer_External = pNewReplicationLayer;

	m_replicationLayerAssignmentAndDeletionQueue.Enqueue([this, pOld = std::move(pOldReplicationLayer), pNew = std::move(pNewReplicationLayer)]() mutable
	{
		AssignAndAsyncDeleteReplicationLayer(std::move(pOld), std::move(pNew));
	});
}

void CNetwork::DestroyReplicationLayer()
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(cigIsMainThread());

	std::shared_ptr<CReplicationLayer> pOldReplicationLayer = std::move(m_pReplicationLayer_External);
	m_replicationLayerAssignmentAndDeletionQueue.Enqueue([this, pOld = std::move(pOldReplicationLayer)]() mutable
	{
		std::shared_ptr<CReplicationLayer> pEmpty;
		AssignAndAsyncDeleteReplicationLayer(std::move(pOld), std::move(pEmpty));
	});
}

CReplicationLayer* CNetwork::GetReplicationLayer() const
{
	return m_pReplicationLayer_External.get();
}

void CNetwork::Release()
{
	if (s_pThis == this || (CRY_ASSERT(s_pThis == this), s_pThis == this))
	{
		this->~CNetwork();
		CRY_ASSERT(s_pThis == nullptr);
	}
}

void CNetwork::SyncWithGame(ENetworkGameSync type)
{
	CRY_ASSERT(type < ENetworkGameSync::eNGS_NUM_ITEMS);
	CIG_PROFILE_SCOPE_HANDLE(s_profileHandlesSync[static_cast<size_t>(type)]);

	if (m_threadQuit.load(std::memory_order_acquire) != 0)
	{
		return;
	}

	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> savingLock(m_savingGameLock, fn, true);
	if (m_bSavingReplicationLayer)
	{
		return;
	}

	if (!m_bSyncWithGameInProgress && type == ENetworkGameSync::eNGS_FrameStart)
	{
		m_bSyncWithGameInProgress = true;
		m_networkPerformance.m_nNetworkSync = -CryGetTicks();
		{
			CIG_PROFILE_SCOPE("CNetwork::DoSyncWithGame_FrameStart");
			if (m_pReplicationLayer_External != nullptr)
			{
				m_pReplicationLayer_External->OnStartNetworkFrame_Sync();
			}
			if (m_pNub != nullptr)
			{
				m_pNub->OnStartNetworkFrame();
			}
			if (m_pReplicationLayer_External != nullptr)
			{
				m_pReplicationLayer_External->OnStartNetworkFrame_Async();
			}
			if (gEnv->pEntitySystem != nullptr)
			{
				gEnv->pEntitySystem->PostNetworkStartUpdate();
			}
		}
		m_networkPerformance.m_nNetworkSync += CryGetTicks();
	}
	else if (m_bSyncWithGameInProgress && type == ENetworkGameSync::eNGS_FrameEnd)
	{
		m_networkPerformance.m_nNetworkSync -= CryGetTicks();
		DoSyncWithGame_FrameEnd();
		m_networkPerformance.m_nNetworkSync += CryGetTicks();
		m_bSyncWithGameInProgress = false;
	}
	else if (type != ENetworkGameSync::eNGS_FrameStart && type != ENetworkGameSync::eNGS_FrameEnd)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown ENetworkGameSync");
	}
}

void CNetwork::GetPerformanceStatistics(SNetworkPerformance* pSizer)
{
	pSizer->m_nNetworkSync = m_networkPerformance.m_nNetworkSync;
	pSizer->m_threadTime = m_threadTimer_MT;
}

void CNetwork::AssignAndAsyncDeleteReplicationLayer(std::shared_ptr<CReplicationLayer>&& pOldReplicationLayer, std::shared_ptr<CReplicationLayer>&& pNewReplicationLayer)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());
	CRY_ASSERT(m_pReplicationLayer_Internal == pOldReplicationLayer);

	m_pReplicationLayer_Internal = std::move(pNewReplicationLayer);
	if (pOldReplicationLayer != nullptr)
	{
		if (gEnv->pJobManager != nullptr)
		{
			static SBackgroundJobRefillQueue* s_refillQueue = nullptr;
			if (s_refillQueue == nullptr)
			{
				gEnv->pJobManager->RegisterRefillQueue(&s_refillQueue);
			}

			SBackgroundJob job;
			job.sJobName = "AsyncDeleteReplicationLayer";
			job.pRefillQueue = s_refillQueue;
			job.pFunctor = [pToDelete = std::move(pOldReplicationLayer)]() mutable
			{
				pToDelete.reset();
			};
			gEnv->pJobManager->SubmitBackgroundWork(job);
		}
		else
		{
			pOldReplicationLayer.reset();
		}
	}
}

void CNetwork::DoSyncWithGame_FrameEnd()
{
	CIG_PROFILE_FUNCTION();
	UpdateProfilingStatistics();

	std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>> batchJobsBlockingMainThread;
	batchJobsBlockingMainThread.reserve(1);
	std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>> batchJobsBlockingNetworkThread;
	batchJobsBlockingNetworkThread.reserve(10);

	static const cig::static_function_name fn(__FUNCSIG__);
	m_globalLock.WLock_CrossThread(fn, true);

	if (m_pReplicationLayer_External != nullptr)
	{
		m_pReplicationLayer_External->OnEndNetworkFrame(batchJobsBlockingMainThread, batchJobsBlockingNetworkThread);
	}

	if (gEnv->pSystem->IsQuitting())
	{
		Shutdown();
		m_globalLock.WUnlock_CrossThread();
		return;
	}

	StripInvalidBatchIds(batchJobsBlockingMainThread);
	StripInvalidBatchIds(batchJobsBlockingNetworkThread);

	SBatchJob<void> wakeUpJob(PROFILE_NETWORK, EBatchJobAccess::eBJA_Default, "NetworkThreadWakeUp");
	wakeUpJob.arrDependOnJobs = std::move(batchJobsBlockingNetworkThread);
	wakeUpJob.SetFunctor([this](void*, const SWorkerThreadContext&)
	{
		m_forceTick.store(true, std::memory_order_release);
		if (CryGetCurrentThreadId() != CNetwork::s_threadId)
		{
			m_socketManager.WakeUp();
		}
		m_globalLock.WUnlock_CrossThread();
	});

	gEnv->pJobManager->QueueBatchJob(wakeUpJob);
	gEnv->pJobManager->SyncBatchJobs(batchJobsBlockingMainThread);
}

void CNetwork::ThreadLoop()
{
	while (m_threadJoinLock.Locked.test_and_set(std::memory_order_acquire))
	{
		_mm_pause();
	}

	s_threadId = CryGetCurrentThreadId();
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

	if (m_pNub != nullptr)
	{
		m_pNub->Init();
	}

	ThreadTimerStart();
	do
	{
		ThreadUpdate();
	}
	while (m_threadQuit.load(std::memory_order_acquire) == 0);
	ThreadTimerStop();

	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());
	std::shared_ptr<CReplicationLayer> pEmpty;
	AssignAndAsyncDeleteReplicationLayer(std::move(m_pReplicationLayer_Internal), std::move(pEmpty));

	if (m_pNub != nullptr)
	{
		m_pNub->Shutdown();
	}

	s_threadId = 0;
	m_threadJoinLock.Locked.clear(std::memory_order_release);
}

void CNetwork::ThreadUpdate()
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

	m_replicationLayerAssignmentAndDeletionQueue.Flush();

	const CTimeValue asyncNow = gEnv->pTimer->GetAsyncTime();
	const bool bTickDue = m_forceTick.load(std::memory_order_acquire) || (asyncNow >= m_timeNextLockedNetworkTick);
	const bool bIsWriteLocked = m_globalLock.IsWriteLocked();
	CRY_ASSERT(!GetGlobalLock().IsHoldingWriteLock());

	if (bTickDue || !bIsWriteLocked)
	{
		m_forceTick.store(false, std::memory_order_release);
		CIG_PROFILE_SCOPE("CNetwork::NetworkTick");
		CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

		if (m_pReplicationLayer_Internal != nullptr)
		{
			m_pReplicationLayer_Internal->NetworkTickPreUpdate();
		}
		if (m_pNub != nullptr)
		{
			m_pNub->NetworkTick();
		}
		if (m_pReplicationLayer_Internal != nullptr)
		{
			m_pReplicationLayer_Internal->NetworkTickPostUpdate();
		}

		m_intQueue.EnqueueStopConsumer();
		m_intQueue.Flush();

		CTimeValue tickInterval;
		tickInterval.SetSeconds(static_cast<float>(CNetCVars::Get().net_thread_tick_milliseconds) * 0.001f);
		m_timeNextLockedNetworkTick = gEnv->pTimer->GetAsyncTime() + tickInterval;
	}

	m_scheduler.StartPhase(CNetScheduler::ESchedulerPhase::UpdateForceStreamedInEntities, false);
	m_scheduler.AwaitPhase(CNetScheduler::ESchedulerPhase::UpdateForceStreamedInEntities);

	CTimeValue nextTimeout = m_timer.GetNextUpdateTime();
	if (nextTimeout > m_timeNextLockedNetworkTick)
	{
		nextTimeout = m_timeNextLockedNetworkTick;
	}

	ThreadTimerStop();
	const bool bHasSocketEvents = m_socketManager.PollWait(nextTimeout);
	ThreadTimerStart();

	m_scheduler.StartPhase(CNetScheduler::ESchedulerPhase::UpdateTimers, true);
	m_timer.Update();
	m_scheduler.AwaitPhase(CNetScheduler::ESchedulerPhase::UpdateTimers);

	if (bHasSocketEvents)
	{
		static const cig::static_function_name fn(__FUNCSIG__);

		m_scheduler.StartPhase(CNetScheduler::ESchedulerPhase::ReadSockets, true);
		m_globalLock.RLock(fn, "", true);
		m_scheduler.StartPhase(CNetScheduler::ESchedulerPhase::ReadPackets, false);
		m_scheduler.AwaitPhase(CNetScheduler::ESchedulerPhase::ReadPackets);
		m_globalLock.RUnlock();
		m_scheduler.AwaitPhase(CNetScheduler::ESchedulerPhase::ReadSockets);

		m_globalLock.WLock(fn, "", true);
		m_scheduler.StartPhase(CNetScheduler::ESchedulerPhase::ProcessReceivedPackets, false);
		m_scheduler.AwaitPhase(CNetScheduler::ESchedulerPhase::ProcessReceivedPackets);
		m_globalLock.WUnlock();
	}

	CReplicationMessageQueue::UpdateMetrics();
}

void CNetwork::ThreadTimerStart()
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());
	gEnv->pCigProfile->BeginFrame(EFrameThreadType::Network);
	gEnv->pCigProfile->BeginFrameSection(EFrameStatSection::Network);
	m_threadTimerCurrent = gEnv->pTimer->GetAsyncTime();
}

void CNetwork::ThreadTimerStop()
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());
	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const CTimeValue delta = now - m_threadTimerCurrent;
	m_threadTimerAccumulator.fetch_add(delta.GetValue(), std::memory_order_relaxed);
	m_threadTimerCurrent = now;
	gEnv->pCigProfile->EndFrameSection(EFrameStatSection::Network);
}

const char* CNetwork::GetHostName()
{
	static const cig::static_function_name fn(__FUNCSIG__);
	{
		m_hostNameLock.RLock(fn, "m_hostNameLock", true);
		if (!m_hostName.empty())
		{
			const char* szCached = m_hostName.c_str();
			m_hostNameLock.RUnlock();
			return szCached;
		}
		m_hostNameLock.RUnlock();
	}

	m_hostNameLock.WLock(fn, "m_hostNameLock", true);
	if (m_hostName.empty())
	{
		m_hostName = Hostname().m_hostname;
	}
	const char* szResult = m_hostName.c_str();
	m_hostNameLock.WUnlock();
	return szResult;
}

void CNetwork::SendCrashInfo(const char* crashInfo) const
{
	if (m_pNub != nullptr)
	{
		const SDisconnectionInfo info(30013, "%s", crashInfo);
		m_pNub->SendDisconnectInfoImmediate_UNSAFE(info);
	}
}

SNetworkProfilingStats CNetwork::ReadProfilingStatistics() const
{
	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(const_cast<CIGCriticalSection&>(m_profiling.m_lock), fn, true);
	return m_profiling.m_stats;
}

void CNetwork::PrePhysicsUpdate()
{
	SyncWithGame(ENetworkGameSync::eNGS_FrameStart);
	m_bNeedsSyncWithGameFrameEnd = true;
}

void CNetwork::PostUpdate()
{
	if (m_bNeedsSyncWithGameFrameEnd && CNetCVars::Get().net_end_frame_mode <= 0)
	{
		SyncWithGame(ENetworkGameSync::eNGS_FrameEnd);
		m_bNeedsSyncWithGameFrameEnd = false;
		if (ISaveManager* pSaveManager = gEnv->pGame->GetISaveManager())
		{
			pSaveManager->PerformPendingSave();
		}
	}
}

void CNetwork::PostAnimationUpdate()
{
	if (m_bNeedsSyncWithGameFrameEnd && CNetCVars::Get().net_end_frame_mode >= 1)
	{
		SyncWithGame(ENetworkGameSync::eNGS_FrameEnd);
		m_bNeedsSyncWithGameFrameEnd = false;
		if (ISaveManager* pSaveManager = gEnv->pGame->GetISaveManager())
		{
			pSaveManager->PerformPendingSave();
		}
	}
}

void CNetwork::UpdateProfilingStatistics()
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(cigIsMainThread());
	CRY_ASSERT(cigIsMainThread());

	const int64_t ticks = m_threadTimerAccumulator.load(std::memory_order_relaxed);
	const CTimeValue elapsed(ticks);
	m_threadTimer_MT = static_cast<float>(elapsed.GetSecondsAsDouble());
	m_threadTimerAccumulator.fetch_sub(ticks, std::memory_order_relaxed);

	SNetworkProfilingStats stats{};
	if (m_pReplicationLayer_External != nullptr)
	{
		m_pReplicationLayer_External->GetProfilingStatistics(stats);
	}
	if (m_pNub != nullptr)
	{
		m_pNub->GetProfilingStatistics(stats);
	}

	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(m_profiling.m_lock, fn, true);
	m_profiling.m_stats = std::move(stats);
}

void CNetwork::FilterDisconnectionInfo(const SDisconnectionInfo& disconnection)
{
	const CNetCVars& cvars = CNetCVars::Get();
	const int action = gEnv->bDedicated ? cvars.net_disconnection_info_action_server : cvars.net_disconnection_info_action_client;
	if (action <= 0)
	{
		return;
	}

	if (cvars.net_disconnection_info_remote_filter != 0)
	{
		const bool bFilterRemote = cvars.net_disconnection_info_remote_filter >= 0;
		if (disconnection.m_bRemote != bFilterRemote)
		{
			return;
		}
	}

	if (!cvars.disconnectErrorIncludeVec.empty())
	{
		if (std::find(cvars.disconnectErrorIncludeVec.begin(), cvars.disconnectErrorIncludeVec.end(), disconnection.m_cause) == cvars.disconnectErrorIncludeVec.end())
		{
			return;
		}
	}

	const char* szReason = disconnection.m_debugReason.c_str();
	for (const CryStringT<char>& excludeReason : cvars.disconnectReasonExcludeVec)
	{
		if (CryStringUtils::stristr(szReason, excludeReason.c_str()) != nullptr)
		{
			return;
		}
	}

	if (!cvars.disconnectReasonIncludeVec.empty())
	{
		bool bMatchedInclude = false;
		for (const CryStringT<char>& includeReason : cvars.disconnectReasonIncludeVec)
		{
			if (ContainsCaseInsensitive(szReason, includeReason.c_str()))
			{
				bMatchedInclude = true;
				break;
			}
		}
		if (!bMatchedInclude)
		{
			return;
		}
	}

	if (action == 1)
	{
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Protocol },
			"TrapDisconnection",
			"Trapped a disconnection error: Error Code $$ Error Reason $$",
			disconnection.m_cause,
			szReason,
			disconnection.m_traceId);
	}
	else if (action == 2)
	{
		CryFatalError("Trapped a disconnection error, forcing a fatal crash: Error Code {%i}, Error Reason {%s}", disconnection.m_cause, szReason);
	}
}

bool CNetwork::AllowAuthoritativeUnstreamables() const
{
	return CNetCVars::Get().net_authoritative_unstreamables_enabled != 0;
}

void CNetwork::SetIsSavingReplicationLayer(bool saving)
{
	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(m_savingGameLock, fn, true);
	m_bSavingReplicationLayer = saving;
}

ITraceContext& CNetwork::GetTraceContext()
{
	return m_netTraceContext;
}

CNetMessenger* CNetwork::GetMessenger() const
{
	return m_pMessenger.get();
}

std::shared_ptr<CSerializedBuffer> CNetwork::AllocateSharedSerializedBuffer(size_t nSizeInBytes)
{
	const SSharedSerializedBufferAlloc<CSerializedBuffer> alloc;
	std::shared_ptr<CSerializedBuffer> pBuffer = std::allocate_shared<CSerializedBuffer>(alloc);
	pBuffer->resize(static_cast<uint32_t>(nSizeInBytes));
	return pBuffer;
}

void CNetwork::AddConnectionIndexReference(const SConnectionId& connectionId)
{
	CConnectionIdManager::Get().AddReference(connectionId);
}

void CNetwork::RemoveConnectionIndexReference(const SConnectionId& connectionId)
{
	CConnectionIdManager::Get().ReleaseReference(connectionId);
}
