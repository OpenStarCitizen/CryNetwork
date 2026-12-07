#include "StdAfx.h"
#include "ReplicationModel.h"

#include <algorithm>
#include <cstdarg>
#include <cstdio>
#include <cstring>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/CET_ReplicationModel.h"
#include "Replication/DGSAssignmentManager.h"
#include "Replication/DGSManager.h"
#include "Replication/Services/EntitySubscriptionServiceClient.h"
#include "Replication/GameContextProxy.h"
#include "Replication/IReplicationView.h"
#include "Replication/LoadCostCalculator.h"
#include "Replication/Services/MissionServiceClient.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationViewEditor.h"
#include "Replication/ReplicationViewEntityGraph.h"
#include "Replication/ReplicationViewNetworkedDummy.h"
#include "Replication/SelectiveOCStreamingManager.h"
#include "Replication/Services/StarHashService.h"
#include "Replication/Services/SpawnResolutionClient.h"
#include "Replication/Services/SpawnResolutionNetworkBridge.h"
#include "Replication/StreamingBubbleManager.h"
#include "Replication/TerritoryManager.h"
#include "Replication/TerritoryManagerLegacy.h"

struct SReplicationModelConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SReplicationModelConfig>;
	friend class ICigStartupConfig;

	SReplicationModelConfig(StartupConfig::IConfigManager* pManager);

public:
	StartupConfig::SValue<int> server_debug_info_update_period;
	StartupConfig::SValue<int> server_debug_info_frame_count;
	StartupConfig::SValue<int> worker_dirty_bits_initial;
	StartupConfig::SValue<int> use_star_hash_time_slicing;
	StartupConfig::SValue<int> track_authority_changes_class_crc;
	StartupConfig::SValue<int> entity_map_reserve_size;
	StartupConfig::SValue<float> missing_parent_rejection_delay;
	StartupConfig::SValue<bool> enable_server_meshing;
};

SReplicationModelConfig::SReplicationModelConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "model", "Replication Model settings")
	, server_debug_info_update_period(this, "server_debug_info_update_period", 30)
	, server_debug_info_frame_count(this, "server_debug_info_frame_count", 1)
	, worker_dirty_bits_initial(this, "worker_dirty_bits_initial", 1024)
	, use_star_hash_time_slicing(this, "use_star_hash_time_slicing", 0)
	, track_authority_changes_class_crc(this, "track_authority_changes_class_crc", 0)
	, entity_map_reserve_size(this, "entity_map_reserve_size", 350000)
	, missing_parent_rejection_delay(this, "missing_parent_rejection_delay", 10.0f)
	, enable_server_meshing(this, "enable_server_meshing", false)
{
}

StartupConfig::SAutoRegisterConfig<SReplicationModelConfig> g_AutoRegConfigSReplicationModelConfig;

SStreamingGroupRootCache::SStreamingGroupRootCache()
	: m_unstreamableStreamingGroupRoots()
	, m_readTimeslice(0LL)
{
	for (SStreamingGroupRootCacheReadInfo& readInfo : m_readInfo)
	{
		readInfo.m_totalWorkTime = CTimeValue(0LL);
		readInfo.m_lastStreamingGroupRootIndex = 0;
		readInfo.m_lastParentStreamingGroupIndex = -1;
		readInfo.m_numFrames = 1;
	}

	m_unstreamableStreamingGroupRoots.reserve(1000);
	m_readTimeslice.SetSeconds(CNetCVars::Get().net_unstreamable_binds_timeslice);
}

CReplicationModel::CReplicationModel(IGameContext* pGameContext, unsigned int flags)
	: m_config(&gEnv->pStartupConfig->GetConfig<SReplicationModelConfig>())
	, m_isDead(false)
	, m_shouldFlushFunctorQueue(false)
	, m_needsCompleteEndNetworkFrame(false)
	, m_workerDirtyVariables()
	, m_establisherQueue("replicationModel.establisher")
	, m_createQueue("replicationModel.create")
	, m_functorQueue("replicationModel.functor")
	, m_stowBuryQueue("replicationModel.stowBury")
	, m_fromGameDirtyEntitiesRWLock()
	, m_fromGameDirtyEntities(1000000000)
	, m_fromGameDirtyEntitiesBackBuffer(1000000000)
	, m_toGameDirtyEntities(1000000000)
	, m_toGameDirtyEntitiesBackBuffer(1000000000)
	, m_toNetworkDirtyEntities(1000000000)
	, m_potentialAuthorityChanges(1000000)
	, m_replicatedEntityPropertiesBitsProfiling(gEnv->pJobManager->GetWorkerThreadCount())
	, m_replicatedEntityPropertiesBitsProfilingNextAnalyticsPost(0LL)
	, m_potentialViewBindChanges(1000000000)
	, m_viewBindChangesFront(1000000000)
	, m_viewBindChangesBack(1000000000)
	, m_timer()
	, m_pEntityGraphView()
	, m_pEditorView()
	, m_pGameContextProxy(pGameContext != nullptr ? std::make_unique<CGameContextProxy>(pGameContext) : nullptr)
	, m_pTerritoryManagerLegacy(nullptr)
	, m_pDGSManager(nullptr)
	, m_pTerritoryManager(nullptr)
	, m_pDGSAssignmentManager(nullptr)
	, m_pSpawnResolutionBridge(nullptr)
	, m_pSpawnResolutionClient(nullptr)
	, m_contextFlags(flags)
	, m_unsubscribeCS()
	, m_subscriptionsBitSet()
	, m_subscriptionsForServersBitSet()
	, m_subscriptionsForAllBatchesBitSet()
	, m_subscriptionsForIndependentlyStreamables()
	, m_subscriptionsForUnstreamables()
	, m_subscriptionsArray()
	, m_authorityMappingArray()
	, m_subscriptionsPlayerMap()
	, m_subscriptionsNetworkNodeMap()
	, m_authorityToPlayerIndexMap()
	, m_connectionsToUnbindFromHierarchyCS()
	, m_connectionsToUnbindFromHierarchy()
	, m_unbindingConnectionIds()
	, m_removedSubscriptionListeners()
	, m_replicatedEntityPtrsByEntityId()
	, m_replicatedEntityLookupIdManager()
	, m_independentlyStreamables()
	, m_pRootReplicatedEntity()
	, m_orphanedEntitiesByMissingParentId()
	, m_pEstablisher(nullptr)
	, m_currentState(eCVS_Initial)
	, m_deferredFinalizeBatchCount(0)
	, m_replicatedEntityEvictionList(100000)
	, m_replicatedEntityDestroyList(1000000)
	, m_remoteServerDebugInfo()
	, m_remoteAuthorityName("Local")
	, m_lastDebugInfoSendTime(0LL)
	, m_frameCounter(0)
	, m_pStarHashService(CStarHashService::Create((m_contextFlags & 3) != 0, m_config->use_star_hash_time_slicing.m_value != 0))
	, m_pSelectiveOCStreamingManager(nullptr)
	, m_pStreamingBubbleManager(nullptr)
	, m_alwaysStreamedInEntityClasses()
	, m_statusPublisherHandle(0)
	, m_unstreamableStreamingGroupRootCache()
	, m_pLoadCostCalculator(nullptr)
	, m_remoteHostTypeCounter()
	, m_abandonedTokensQueue()
	, m_isProcessingUnbinds(false)
	, m_entitySubscriptionServiceClient(std::make_unique<CEntitySubscriptionServiceClient>(this))
	, m_missionServiceClient(std::make_unique<CMissionServiceClient>(this))
	, m_dummyServerViews()
{
	m_workerDirtyVariables.resize(gEnv->pJobManager->GetWorkerThreadCount());
	for (CCigDynamicBitSet<64>& workerDirtyVariables : m_workerDirtyVariables)
	{
		workerDirtyVariables.Reserve(m_config->worker_dirty_bits_initial.m_value);
	}

	if (m_pGameContextProxy != nullptr && m_pGameContextProxy->HasContextFlag(eGSF_LocalOnly) && (m_contextFlags & 1) != 0)
	{
		m_pSelectiveOCStreamingManager = new CSelectiveOCStreamingManager(this);
	}

	m_pStreamingBubbleManager = std::make_unique<CStreamingBubbleManager>(this, m_pStarHashService != nullptr);

	const bool isReplicantService = gEnv->bDedicated
		? (static_cast<void>(gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>()), gEnv->bIsService)
		: (gEnv->bServer && gEnv->bClient && gEnv->bIsService);

	if (isReplicantService)
	{
		const int territoryManagerMode = CNetCVars::Get().net_use_territory_manager;
		if (territoryManagerMode > 0)
		{
			m_pTerritoryManagerLegacy = std::make_unique<CTerritoryManagerLegacy>(this, static_cast<CTerritoryManagerLegacy::ETerritoryMode>(territoryManagerMode));
		}

		if (m_config->enable_server_meshing.m_value != 0)
		{
			CigFixedSizeFunction<8, 0, void(unsigned int)> onTerritoriesSetupFinished = [this](unsigned int numTerritories)
			{
				CRY_ASSERT(m_pDGSManager->m_phase == 0);
				m_pDGSManager->m_maxDGSCount = numTerritories;
				m_pDGSManager->UpdateScalingProposal();
			};
			m_pTerritoryManager = std::make_unique<CTerritoryManager>(this, m_functorQueue, std::move(onTerritoriesSetupFinished));
			m_pDGSManager = std::make_unique<CDGSManager>();
			m_pDGSAssignmentManager = std::make_unique<CDGSAssignmentManager>(*this, *m_pDGSManager, m_pTerritoryManager.get());
		}

		if (m_pTerritoryManagerLegacy != nullptr && m_pDGSAssignmentManager != nullptr)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Assignment/Territory Manager Conflict",
				"Both the old territory manager and new server meshing manager classes are enabled - defaulting to new, set net_use_territory_manager cvar to 0 to disable old, set net.rl.model.enable.server.meshing to false to disable new. ",
				STraceScope::GetTraceId());
			m_pTerritoryManagerLegacy.reset();
		}
	}

	const bool isDedicatedServer = gEnv->bDedicated && !gEnv->bIsService;
	const bool isHybridDGS = isDedicatedServer && (gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>().connect_to_hybrid.m_value != 0);
	if (isHybridDGS || isDedicatedServer)
	{
		m_pSpawnResolutionBridge = std::make_unique<CSpawnResolutionNetworkBridge>(this);
	}

	const bool isReplicationServer = gEnv->bDedicated
		? (gEnv->bIsService || (gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>().connect_to_hybrid.m_value == 0))
		: (gEnv->bServer && gEnv->bClient);
	if (isReplicationServer)
	{
		m_pSpawnResolutionClient = std::make_unique<CSpawnResolutionClient>(this, m_pSpawnResolutionBridge.get());
	}

	m_replicatedEntityPtrsByEntityId.Reserve(m_config->entity_map_reserve_size.m_value);
	m_abandonedTokensQueue.reserve(1024);

	for (unsigned int i = 0; i < 1024; ++i)
	{
		m_authorityMappingArray[i] = i;
	}

	CRY_ASSERT(!m_pEstablisher);
	CRY_ASSERT(m_currentState == eCVS_Initial);
	m_pEstablisher = std::make_unique<CContextEstablisher>("CReplicationModel", gEnv->pSystem->GetLocalSession());

	AddModelWaitForViews(m_pEstablisher.get(), this);
	AddCreateModelViews(m_pEstablisher.get(), this, eCVS_LoadMap);
	AddInitEntityClassRegistry(m_pEstablisher.get(), eCVS_LoadMap);
	if (!isReplicationServer)
	{
		AddFetchDatabaseVersion(m_pEstablisher.get(), eCVS_LoadMap);
	}

	const EContextViewState connectToMeshState = (m_pGameContextProxy != nullptr) ? eCVS_Populate : eCVS_InGame;
	AddConnectToMesh(m_pEstablisher.get(), this, connectToMeshState);
	AddSetupTerritories(m_pEstablisher.get(), this, eCVS_ReadyToReplicate);
	AddWaitForSolarSystem(m_pEstablisher.get(), this, eCVS_ReplicateSolarSystem);
	AddCacheSolarSystemStreamingGroupRoots(m_pEstablisher.get(), this, eCVS_ReplicateUnstreamables);

	if (isReplicantService)
	{
		AddShardLoaded(m_pEstablisher.get(), eCVS_ReadyToStream);
		AddSetSupervisorStatus(m_pEstablisher.get());
	}

	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->InitGlobalEstablishmentTasks(m_pEstablisher.get());
	}

	QueueModelTickEstablisher();

	if (isHybridDGS && CNetCVars::Get().net_enable_load_cost_calculation > 0)
	{
		m_pLoadCostCalculator = std::make_unique<CLoadCostCalculator>(this);
	}

	if (ITextModeConsole* pTextModeConsole = gEnv->pSystem->GetITextModeConsole())
	{
		m_statusPublisherHandle = pTextModeConsole->RegisterStatusPublisher(
			static_cast<EDevTeam>(15),
			[this](std::vector<SStatusBufferEntry>& statusBuffers)
			{
				PublishConsoleStatusBuffers(statusBuffers);
			});
	}

	m_alwaysStreamedInEntityClasses = { 0x30EDA55Du, 0x72EAB6EDu };
}

CReplicationModel::~CReplicationModel()
{
	m_isDead = true;

	{
		CIG_PROFILE_SCOPE("Destroy CGameContextProxy");
		m_pGameContextProxy.reset();
	}

	if (ITextModeConsole* pTextModeConsole = gEnv->pSystem->GetITextModeConsole())
	{
		pTextModeConsole->UnregisterStatusPublisher(static_cast<EDevTeam>(15), m_statusPublisherHandle);
	}

	OnDisconnection(SDisconnectionInfo(30051, "OnReplicationModelDead"));
	UnbindUnsubscribedConnectionsFromHierarchy();

	CRY_ASSERT_MESSAGE(m_subscriptionsBitSet.None(), "Replication has remaining view subscriptions while getting destroyed");

	if (m_pRootReplicatedEntity.IsValid())
	{
		std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> toDestroy;
		toDestroy.push_back(m_pRootReplicatedEntity);
		m_pRootReplicatedEntity->ForEachChildRecursive([&toDestroy](CigPODWeakPtr<CReplicatedEntity> pChild)
		{
			toDestroy.push_back(pChild);
		});
		std::reverse(toDestroy.begin(), toDestroy.end());
		DestroyReplicatedEntities(toDestroy);
	}

	m_replicatedEntityPtrsByEntityId.Clear();
	m_pRootReplicatedEntity.Reset();

	m_fromGameDirtyEntities.Reset(0);
	m_fromGameDirtyEntitiesBackBuffer.Reset(0);
	m_potentialViewBindChanges.Reset(0);
	m_viewBindChangesFront.Reset(0);
	m_viewBindChangesBack.Reset(0);
	m_toGameDirtyEntities.Reset(0);
	m_toGameDirtyEntitiesBackBuffer.Reset(0);
	m_toNetworkDirtyEntities.Reset(0);
	m_replicatedEntityDestroyList.Reset(0);
	m_replicatedEntityEvictionList.Reset(0);
	m_potentialAuthorityChanges.Reset(0);

	delete m_pSelectiveOCStreamingManager;
	m_pSelectiveOCStreamingManager = nullptr;

	delete m_pStarHashService;
	m_pStarHashService = nullptr;
}

void CReplicationModel::OnStartNetworkFrame_Sync()
{
	CIG_PROFILE_SCOPE("CReplicationModel::OnStartNetworkFrame_Sync");

	if (m_pGameContextProxy != nullptr)
	{
		CNetGlobalLock::SReadLock globalReadLock(CNetwork::s_pThis->m_globalLock, __FUNCSIG__, "");
		m_pGameContextProxy->FlushSyncToGameQueue();
		WriteReplicatedEntityChangesToGame();
		m_pGameContextProxy->PrepareAsyncToGameQueues();
	}

	if (m_pSpawnResolutionBridge != nullptr)
	{
		m_pSpawnResolutionBridge->MainThreadTick();
	}

	if (m_pLoadCostCalculator != nullptr)
	{
		m_pLoadCostCalculator->MainThreadTick();
	}

	if (!m_establisherQueue.Empty())
	{
		CNetGlobalLock::SWriteLock globalWriteLock(CNetwork::s_pThis->m_globalLock, __FUNCSIG__, "");
		m_establisherQueue.EnqueueStopConsumer();
		m_establisherQueue.Flush();
	}
}

void CReplicationModel::OnEndNetworkFrame(std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingMainThreadOut, std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingNetworkThreadOut)
{
	CIG_PROFILE_SCOPE("CReplicationModel::OnEndNetworkFrame");

	m_createQueue.Flush();

	if (m_pGameContextProxy != nullptr)
	{
		JobManager::EBatchID readJobId = ReadReplicatedEntityChangesFromGame();
		batchJobsBlockingMainThreadOut.push_back(readJobId);
		batchJobsBlockingNetworkThreadOut.push_back(readJobId);

		if (m_pGameContextProxy != nullptr && m_pStreamingBubbleManager != nullptr)
		{
			m_pStreamingBubbleManager->m_trackedBubbleChanges.Flush();
			if (gEnv->pEntitySystem != nullptr)
			{
				m_pStreamingBubbleManager->ReadUpdateBubblesFromGame();
			}
		}
	}

	if (!gEnv->bIsService && !gEnv->bClient)
	{
		CTimeValue currentTime = gEnv->pTimer->GetAsyncTime();
		CTimeValue elapsed = currentTime - m_lastDebugInfoSendTime;
		float elapsedMs = static_cast<float>(elapsed.GetSecondsAsDouble() * 1000.0);
		++m_frameCounter;
		if (m_frameCounter >= static_cast<unsigned int>(m_config->server_debug_info_frame_count.m_value))
		{
			if (static_cast<float>(m_config->server_debug_info_update_period.m_value) <= elapsedMs)
			{
				SDebugServerInfo debugServerInfo;
				debugServerInfo.m_lastFrameTime = gEnv->pTimer->GetLastFrameTime();
				debugServerInfo.m_shardPlayerCount = 0;
				debugServerInfo.m_serverPlayerCount = 0;
				ApplyToViews(m_subscriptionsBitSet, 1, [&debugServerInfo](std::shared_ptr<IReplicationView> pView)
				{
					pView->SendDebugServerInfo(debugServerInfo);
				});
				m_lastDebugInfoSendTime = currentTime;
				m_frameCounter = 0;
			}
		}
	}

	if (!m_shouldFlushFunctorQueue)
	{
		m_functorQueue.EnqueueStopConsumer();
		m_shouldFlushFunctorQueue = true;
	}
}

void CReplicationModel::RecvDebugForceRebindEntity(EntityId entityId, std::weak_ptr<IReplicationView> pOriginatingView)
{
	CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = GetReplicatedEntity(entityId);
	if (pConstRepEnt.IsValid())
	{
		std::shared_ptr<IReplicationView> pOriginatingViewLocked = pOriginatingView.lock();
		if (pOriginatingViewLocked != nullptr)
		{
			CCigBitSet<1024> viewBitSet;
			viewBitSet.Set(pOriginatingViewLocked->GetConnectionId().GetIndex());
			CigPODWeakPtr<CReplicatedEntity> pRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(pConstRepEnt);
			StreamingUnbindFromViews(pRepEnt, viewBitSet);
			StreamingBindToViews(pRepEnt, viewBitSet);
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(32), static_cast<ETraceTag>(165) },
				"Force Rebind Success",
				"A force rebind command has executed successfully. EntityId[$$($$)]",
				STraceScope::GetTraceId(),
				entityId,
				pConstRepEnt->GetClass()->GetName());
		}
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(32), static_cast<ETraceTag>(165) },
			"Force Rebind Failed (Invalid Entity)",
			"The target entity of a force rebind command does not exist. EntityId[$$]",
			STraceScope::GetTraceId(),
			entityId);
	}
}

void CReplicationModel::RecvDebugServerInfo(IReplicationView* pSourceView, const SDebugServerInfo& serverInfo)
{
	if (GetLocalHostType() == EHostType::GameClient)
	{
		m_remoteServerDebugInfo = serverInfo;
	}
	else if (GetLocalHostType() == EHostType::Replicant)
	{
		cig::phmap_adapter::flat_hash_map<SNetworkNodeId, CCigBitSet<1024>, cig::hash<SNetworkNodeId>, cig::equal_to<SNetworkNodeId>, eastl::allocator>::const_iterator it = m_authorityToPlayerIndexMap.find(pSourceView->GetRemoteNetworkNodeId());
		if (it != m_authorityToPlayerIndexMap.end())
		{
			SDebugServerInfo extendedServerInfo = pSourceView->GetDebugServerInfo();
			extendedServerInfo.m_shardPlayerCount = m_remoteHostTypeCounter[static_cast<size_t>(EHostType::GameClient)];
			extendedServerInfo.m_serverPlayerCount = it->second.Count();
			ApplyToViews(it->second, 1, [&extendedServerInfo](std::shared_ptr<IReplicationView> pView)
			{
				pView->SendDebugServerInfo(extendedServerInfo);
			});
		}
	}
}

void CReplicationModel::SendDebugAuthorityChangeInfo(std::shared_ptr<IReplicationView> pNewAuthority, std::shared_ptr<IReplicationView> pOldAuthority)
{
	if (pNewAuthority != nullptr)
	{
		if (pOldAuthority != nullptr)
		{
			const char* sProcessName = pOldAuthority->GetProcessName();
			pNewAuthority->SendDebugAuthorityChangeInfo(sProcessName != nullptr ? eastl::basic_string_view<char>(sProcessName) : eastl::basic_string_view<char>());
		}
		else
		{
			pNewAuthority->SendDebugAuthorityChangeInfo(eastl::basic_string_view<char>("NO AUTHORITY"));
		}
	}
}

void CReplicationModel::RecvDebugAuthorityChangeInfo(IReplicationView* pSourceView, CryStringT<char>&& authorityProcessName)
{
	if (GetLocalHostType() == EHostType::GameClient)
	{
		m_remoteAuthorityName = std::move(authorityProcessName);
	}
}

CigPODWeakPtr<const CReplicatedEntity> CReplicationModel::ExternalGetReplicatedEntity(EntityId entityId) const
{
	CIG_PROFILE_SCOPE("CReplicationModel::ExternalGetReplicatedEntity");

	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = GetReplicatedEntity(entityId);
	for (CigPODWeakPtr<const CReplicatedEntity> pAncestor = pRepEnt; pAncestor.IsValid(); pAncestor = pAncestor->GetParent())
	{
		if ((pAncestor->GetModifiers() & 0x400) != 0)
		{
			return CigPODWeakPtr<const CReplicatedEntity>();
		}
	}
	return pRepEnt;
}

CigPODWeakPtr<const CReplicatedEntity> CReplicationModel::GetReplicatedEntity(EntityId entityId) const
{
	return m_replicatedEntityPtrsByEntityId.Find(entityId);
}

CigPODWeakPtr<const CReplicatedEntity> CReplicationModel::ExternalGetRootReplicatedEntity() const
{
	return m_pRootReplicatedEntity;
}

bool CReplicationModel::HasReplicatedEntity(EntityId entityId) const
{
	return ExternalGetReplicatedEntity(entityId).IsValid();
}

bool CReplicationModel::IsBindCullingEnabled() const
{
	return (m_contextFlags & 2) != 0;
}

void CReplicationModel::OnDisconnection(const SDisconnectionInfo& disconnectionInfo)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	m_pEstablisher.reset();
	ApplyToViews(m_subscriptionsBitSet, 1u, [disconnectionInfo](const std::shared_ptr<IReplicationView>& pView)
	{
		pView->Disconnect(SDisconnectionInfo(disconnectionInfo));
	});
}

void CReplicationModel::Editor_CloneAllBinds(std::vector<SNetworkBindParams>& outParams) const
{
	CNetwork::s_pThis->m_globalLock.RLock(cig::static_function_name(__FUNCSIG__), "", true);
	if (m_pRootReplicatedEntity.IsValid())
	{
		outParams.reserve(m_replicatedEntityPtrsByEntityId.Size());
		outParams.emplace_back(m_pRootReplicatedEntity->CopyBindParams());
		m_pRootReplicatedEntity->ForEachChildRecursive([&outParams](CigPODWeakPtr<CReplicatedEntity> pChild)
		{
			outParams.emplace_back(pChild->CopyBindParams());
		});
	}
	CNetwork::s_pThis->m_globalLock.RUnlock();
}

void CReplicationModel::ChangeSubscription(std::shared_ptr<IReplicationView> pListener, unsigned int events)
{
	if (!pListener)
	{
		return;
	}

	const unsigned int connectionIndex = pListener->GetConnectionId().GetIndex();
	if (connectionIndex >= 1024)
	{
		CryFatalError("Connection index out of range");
		return;
	}

	if (events == 0)
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
			"View Is Subscribing To Nothing",
			"Views must either subscribe to events or unsubscribe. connectionId=[$$, $$]",
			cigTraceFld_UInt(pListener->GetConnectionId().GetIndex()),
			cigTraceFld_UInt(pListener->GetConnectionId().GetSalt()));
		return;
	}

	SSubscription& subscription = m_subscriptionsArray[connectionIndex];
	const unsigned int oldEvents = subscription.events;
	CRY_ASSERT_MESSAGE(
		static_cast<bool>(events & eRVE_UnstreamableBinds) >= static_cast<bool>(oldEvents & eRVE_UnstreamableBinds),
		"Once an IReplicationView enters a state that allows binding Unstreamables all subsequent states must also allow it");
	CRY_ASSERT_MESSAGE(
		static_cast<bool>(events & eRVE_StreamableBinds) >= static_cast<bool>(oldEvents & eRVE_StreamableBinds),
		"Once an IReplicationView enters a state that allows binding Streamables all subsequent states must also allow it");
	CRY_ASSERT_MESSAGE(
		static_cast<bool>(events & eRVE_ViewSync) >= static_cast<bool>(oldEvents & eRVE_ViewSync),
		"Once an IReplicationView enters a state that allows View Sync all subsequent states must also allow it");
	CRY_ASSERT_MESSAGE(
		static_cast<bool>(events & eRVE_RemoteMethodsAndTokens) >= static_cast<bool>(oldEvents & eRVE_RemoteMethodsAndTokens),
		"Once an IReplicationView enters a state that allows Remote Methods all subsequent states must also allow it");
	CRY_ASSERT_MESSAGE(
		static_cast<bool>(events & eRVE_NoBindCulling) >= static_cast<bool>(oldEvents & eRVE_NoBindCulling),
		"Once an IReplicationView enters a state that disallow bind culling all subsequent states must also disallow it");
	CRY_ASSERT_MESSAGE(
		static_cast<bool>(events & eRVE_IndependentlyStreamables) >= static_cast<bool>(oldEvents & eRVE_IndependentlyStreamables),
		"Once an IReplicationView enters a state that allows binding independently streamables all subsequent states must also allow it");

	subscription.events = events;
	if ((events & eRVE_UnstreamableBinds) != 0)
	{
		m_subscriptionsForUnstreamables.Set(connectionIndex);
	}
	if ((events & eRVE_NoBindCulling) != 0)
	{
		m_subscriptionsForAllBatchesBitSet.Set(connectionIndex);
	}

	const EHostType remoteHostType = pListener->GetRemoteHostType();
	if (subscription.pListener == nullptr)
	{
		subscription.pListener = pListener;
		CRY_ASSERT(!m_subscriptionsBitSet.Test(connectionIndex));
		m_subscriptionsBitSet.Set(connectionIndex);
		if (remoteHostType == EHostType::GameServer)
		{
			m_subscriptionsForServersBitSet.Set(connectionIndex);
		}
		if (static_cast<unsigned int>(remoteHostType) < static_cast<unsigned int>(EHostType::NUM_TYPES))
		{
			++m_remoteHostTypeCounter[static_cast<size_t>(remoteHostType)];
		}
		pListener->OnModelChangedState(m_currentState);
		QueueViewTickEstablisher(pListener);
	}
	else
	{
		CRY_ASSERT_MESSAGE(
			subscription.pListener == pListener,
			"Different IReplicationView objects have same connection index - old: name[%s] connectionId[{%u, %u}], new: name[%s] connectionId[{%u, %u}] ",
			subscription.pListener->GetName(),
			subscription.pListener->GetConnectionId().GetIndex(),
			subscription.pListener->GetConnectionId().GetSalt(),
			pListener->GetName(),
			pListener->GetConnectionId().GetIndex(),
			pListener->GetConnectionId().GetSalt());
		CRY_ASSERT(m_subscriptionsBitSet.Test(connectionIndex));
	}

	const EntityId playerEntityId = subscription.pListener->GetClientPlayerEntityId();
	const SNetworkNodeId nodeId = subscription.pListener->GetRemoteNetworkNodeId();
	if (remoteHostType == EHostType::GameClient
		&& (events & eRVE_StreamableBinds) != 0
		&& m_authorityMappingArray[connectionIndex] == connectionIndex)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pPlayerEntity = GetReplicatedEntity(playerEntityId);
		if (pPlayerEntity.IsValid())
		{
			if (const std::shared_ptr<IReplicationView> pAuthorityView = pPlayerEntity->GetAuthoritativeHost().lock())
			{
				m_authorityMappingArray[connectionIndex] = pAuthorityView->GetConnectionId().GetIndex();
			}
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
				"Player Entity Missing (Model Change Subscription)",
				"Client is ready to stream but player entity doesn't exist. playerId=$$ connectionId=[$$, $$] nodeId=$$",
				cigTraceFld_PlayerId(playerEntityId),
				cigTraceFld_UInt(pListener->GetConnectionId().GetIndex()),
				cigTraceFld_UInt(pListener->GetConnectionId().GetSalt()),
				cigTraceFld_NetworkNodeId(nodeId));
		}
	}

	if (playerEntityId)
	{
		m_subscriptionsPlayerMap.try_emplace(playerEntityId, subscription.pListener->GetConnectionId().GetIndex());
	}
	if (nodeId.IsValid())
	{
		m_subscriptionsNetworkNodeMap.try_emplace(nodeId, subscription.pListener->GetConnectionId().GetIndex());
	}

	if (GetLocalHostType() != EHostType::Replicant)
	{
		return;
	}

	if (remoteHostType == EHostType::GameServer || subscription.pListener->GetConnectionId() == SConnectionId::LocalGameConnectionId())
	{
		m_authorityToPlayerIndexMap.try_emplace(nodeId);
	}

	if (remoteHostType == EHostType::GameClient)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pPlayerEntity = GetReplicatedEntity(playerEntityId);
		if (pPlayerEntity.IsValid())
		{
			if (const std::shared_ptr<IReplicationView> pAuthorityView = pPlayerEntity->GetAuthoritativeHost().lock())
			{
				m_authorityToPlayerIndexMap[pAuthorityView->GetRemoteNetworkNodeId()].Set(subscription.pListener->GetConnectionId().GetIndex());
			}
		}
	}
}

void CReplicationModel::Unsubscribe(std::shared_ptr<IReplicationView> pListener)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	const SConnectionId connectionId = pListener->GetConnectionId();
	const unsigned int connectionIndex = connectionId.GetIndex();
	SSubscription& subscription = m_subscriptionsArray[connectionIndex];

	if (subscription.events != 0 && subscription.pListener != nullptr)
	{
		m_unsubscribeCS.Lock(cig::static_function_name(__FUNCSIG__), true);

		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
			"Removed Subscription",
			"Removed subscription for connection. connectionId=[$$, $$]",
			cigTraceFld_UInt(pListener->GetConnectionId().GetIndex()),
			cigTraceFld_UInt(pListener->GetConnectionId().GetSalt()));

		m_subscriptionsPlayerMap.erase(subscription.pListener->GetClientPlayerEntityId());
		m_subscriptionsNetworkNodeMap.erase(subscription.pListener->GetRemoteNetworkNodeId());

		if (m_pTerritoryManagerLegacy != nullptr)
		{
			if (subscription.pListener->GetRemoteHostType() == EHostType::GameServer)
			{
				m_pTerritoryManagerLegacy->MapTerritoriesToConnectionIndexForServer(subscription.pListener, 0xFFFFFFFFu);
				m_pTerritoryManagerLegacy->OnGameServerUnsubscription(subscription.pListener);
			}
		}

		const EHostType remoteHostType = pListener->GetRemoteHostType();
		if (remoteHostType == EHostType::GameServer)
		{
			if (m_pDGSManager != nullptr)
			{
				m_pDGSManager->OnDGSDisconnected(subscription.pListener);
			}
			m_pSpawnResolutionClient->NotifyServerViewRemoval(pListener);

			CCigBitSet<1024>& playerIndices = m_authorityToPlayerIndexMap[pListener->GetRemoteNetworkNodeId()];
			for (int index = playerIndices.FindFirstSet(0); index < 1024; index = playerIndices.FindFirstSet(index + 1))
			{
				m_authorityMappingArray[index] = static_cast<unsigned int>(index);
			}

			m_authorityToPlayerIndexMap.erase(subscription.pListener->GetRemoteNetworkNodeId());
		}
		else if (remoteHostType == EHostType::GameClient)
		{
			const unsigned int clientIndex = pListener->GetConnectionId().GetIndex();
			m_authorityMappingArray[clientIndex] = clientIndex;
			for (std::pair<const SNetworkNodeId, CCigBitSet<1024>>& entry : m_authorityToPlayerIndexMap)
			{
				entry.second.Reset(subscription.pListener->GetConnectionId().GetIndex());
			}
		}

		if (static_cast<unsigned int>(remoteHostType) < static_cast<unsigned int>(EHostType::NUM_TYPES))
		{
			--m_remoteHostTypeCounter[static_cast<size_t>(remoteHostType)];
		}

		m_unsubscribeCS.Unlock();
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
			"View Unsubscribing From Invalid Subscription",
			"View does not appear to have been subscribed. connectionId=[$$, $$]",
			cigTraceFld_UInt(pListener->GetConnectionId().GetIndex()),
			cigTraceFld_UInt(pListener->GetConnectionId().GetSalt()));
	}

	if (subscription.pListener == m_pEntityGraphView)
	{
		m_pEntityGraphView.reset();
	}

	m_connectionsToUnbindFromHierarchyCS.Lock(cig::static_function_name(__FUNCSIG__), true);
	m_removedSubscriptionListeners.push_back(std::move(subscription.pListener));
	subscription.events = 0;
	m_subscriptionsBitSet.Reset(connectionIndex);
	m_subscriptionsForServersBitSet.Reset(connectionIndex);
	m_subscriptionsForAllBatchesBitSet.Reset(connectionIndex);
	m_subscriptionsForUnstreamables.Reset(connectionIndex);
	m_unstreamableStreamingGroupRootCache.m_readInfo[connectionIndex].m_bindingEntities.clear();
	m_unstreamableStreamingGroupRootCache.m_readInfo[connectionIndex].m_numFrames = 1;
	m_unstreamableStreamingGroupRootCache.m_readInfo[connectionIndex].m_totalWorkTime = CTimeValue(0);
	m_unstreamableStreamingGroupRootCache.m_readInfo[connectionIndex].m_lastStreamingGroupRootIndex = 0;
	m_unstreamableStreamingGroupRootCache.m_readInfo[connectionIndex].m_entityBatches.clear();
	m_connectionsToUnbindFromHierarchy.Set(connectionIndex);
	m_unbindingConnectionIds.push_back(connectionId);
	m_connectionsToUnbindFromHierarchyCS.Unlock();
}

void CReplicationModel::UnbindUnsubscribedConnectionsFromHierarchy()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	CNetGlobalLock* pGlobalLock = &CNetwork::s_pThis->m_globalLock;
	pGlobalLock->WLock(cig::static_function_name(__FUNCSIG__), "", true);

	if (!m_connectionsToUnbindFromHierarchyCS.TryLock(cig::static_function_name(__FUNCSIG__)))
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
			"Unexpected Lock While Processing Unsubscriptions",
			"A view is unsubscribing while unsubscriptions are being processed");
		m_connectionsToUnbindFromHierarchyCS.Lock(cig::static_function_name(__FUNCSIG__), true);
	}

	if (m_connectionsToUnbindFromHierarchy.Any())
	{
		const CCigBitSet<1024> mask = ~m_connectionsToUnbindFromHierarchy;

		for (const SConnectionId& connectionId : m_unbindingConnectionIds)
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
				"Clearing Disconnected Binds",
				"Clearing disconnected binds for connectionId=[$$, $$]",
				cigTraceFld_UInt(connectionId.GetIndex()),
				cigTraceFld_UInt(connectionId.GetSalt()));
		}

		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : m_independentlyStreamables)
		{
			pRepEnt->MaskBoundViews(mask);
		}

		if (m_pRootReplicatedEntity.IsValid())
		{
			struct SUnbindFromHierarchy
			{
				CReplicationModel* m_pModel;
				const CCigBitSet<1024>& m_connectionsToUnbind;
				const CCigBitSet<1024>& m_mask;

				bool operator()(CigPODWeakPtr<CReplicatedEntity> pRepEnt) const
				{
					if (!pRepEnt->GetBoundViews().Intersects(m_connectionsToUnbind))
					{
						return false;
					}

					pRepEnt->MaskBoundViews(m_mask);

					if ((pRepEnt->GetParentAttachId() == 1186995890u
							&& (pRepEnt->GetFlags() & (ENTITY_FLAG_REPLICATION_ROOT | ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED)) == ENTITY_FLAG_REPLICATION_ROOT)
						|| (pRepEnt->GetModifiers() & 0x800u) != 0)
					{
						if (const std::shared_ptr<IReplicationView> pAuthority = pRepEnt->GetAuthoritativeHost().lock())
						{
							if (m_connectionsToUnbind.Test(pAuthority->GetConnectionId().GetIndex()))
							{
								if (pRepEnt->IsFullyBoundToAnyServerView())
								{
									m_pModel->QueuePotentialAuthorityChanges(pRepEnt);
								}
							}
						}
					}

					return true;
				}
			};

			const SUnbindFromHierarchy unbindFunctor{ this, m_connectionsToUnbindFromHierarchy, mask };
			if (unbindFunctor(m_pRootReplicatedEntity))
			{
				m_pRootReplicatedEntity->ForEachChildRecursive(unbindFunctor);
			}
		}

		for (const std::shared_ptr<IReplicationView>& pListener : m_removedSubscriptionListeners)
		{
			if (pListener != nullptr)
			{
				if (m_pTerritoryManager != nullptr && pListener->GetRemoteHostType() == EHostType::GameServer)
				{
					m_pTerritoryManager->OnReplicationViewDisconnected(pListener);
				}

				if (pListener->GetRemoteHostType() == EHostType::GameClient)
				{
					const CigPODWeakPtr<const CReplicatedEntity> pPlayerEntity = GetReplicatedEntity(pListener->GetClientPlayerEntityId());
					if (pPlayerEntity.IsValid())
					{
						CReplicatedEntity* pMutablePlayerEntity = const_cast<CReplicatedEntity*>(pPlayerEntity.Get());
						pMutablePlayerEntity->ClearBoundToView(pListener->GetConnectionId());
						pMutablePlayerEntity->ForEachChildRecursive([pListener](CigPODWeakPtr<CReplicatedEntity> pChild)
						{
							pChild->ClearBoundToView(pListener->GetConnectionId());
						});
					}
				}
			}
		}

		m_unbindingConnectionIds.clear();
		m_connectionsToUnbindFromHierarchy.Reset();
		m_removedSubscriptionListeners.clear();
	}

	m_connectionsToUnbindFromHierarchyCS.Unlock();
	if (pGlobalLock != nullptr)
	{
		pGlobalLock->WUnlock();
	}
}

void CReplicationModel::OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (pRepEnt.IsValid())
	{
		ApplyToViews(pRepEnt->GetBoundViews(), eRVE_ViewSync, [pRepEnt](const std::shared_ptr<IReplicationView>& pView)
		{
			pView->OnEntityAuthorityEstablished(pRepEnt);
		});
	}
}

void CReplicationModel::RecvPlayerInstanceId(const EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId)
{
	m_pStreamingBubbleManager->UpdatePlayerInstanceId(playerId, slot, instanceId);
}

void CReplicationModel::OnStowPolicyChanged(CigPODWeakPtr<CReplicatedEntity> pRepEnt, const SAutoStowPolicy& policy)
{
	if (pRepEnt)
	{
		const bool isLocalHostReplicant = GetLocalHostType() == EHostType::Replicant;
		if (pRepEnt->SetAutoStowPolicy(policy, isLocalHostReplicant))
		{
			QueueToNetworkDirtyEntity(pRepEnt, 0x800u);
		}
	}
}

const CReplicationModel::SSubscription* CReplicationModel::GetSubscriptionByConnectionId(const SConnectionId& connectionId) const
{
	if (connectionId.GetIndex() >= m_subscriptionsArray.size())
	{
		return nullptr;
	}

	const SSubscription& subscription = m_subscriptionsArray[connectionId.GetIndex()];
	if (!subscription.pListener || subscription.pListener->GetConnectionId() != connectionId)
	{
		return nullptr;
	}

	return &subscription;
}

const CReplicationModel::SSubscription* CReplicationModel::GetSubscriptionByPlayerEntityId(EntityId playerId) const
{
	std::unordered_map<EntityId, unsigned int>::const_iterator it = m_subscriptionsPlayerMap.find(playerId);
	if (it == m_subscriptionsPlayerMap.end())
	{
		return nullptr;
	}

	const SSubscription& subscription = m_subscriptionsArray[it->second];
	if (!subscription.pListener)
	{
		return nullptr;
	}

	return &subscription;
}

const CReplicationModel::SSubscription* CReplicationModel::GetSubscriptionByNetworkNodeId(SNetworkNodeId nodeId) const
{
	std::unordered_map<SNetworkNodeId, unsigned int>::const_iterator it = m_subscriptionsNetworkNodeMap.find(nodeId);
	if (it == m_subscriptionsNetworkNodeMap.end())
	{
		return nullptr;
	}

	const SSubscription& subscription = m_subscriptionsArray[it->second];
	if (!subscription.pListener)
	{
		return nullptr;
	}

	return &subscription;
}

template <typename Functor>
void CReplicationModel::ApplyToViews(const CCigBitSet<1024>& viewBitSet, unsigned int eventFilter, Functor&& functor) const
{
	for (int i = viewBitSet.FindFirstSet(0); i < viewBitSet.Size(); i = viewBitSet.FindFirstSet(i + 1))
	{
		const SSubscription& subscription = m_subscriptionsArray[i];
		if (subscription.pListener)
		{
			if ((subscription.events & eventFilter) != 0)
			{
				functor(subscription.pListener.get());
			}
		}
		else
		{
			CryAutoLock<CIGCriticalSection_NonRecursive> lock(const_cast<CIGCriticalSection_NonRecursive&>(m_connectionsToUnbindFromHierarchyCS));
			if (!m_connectionsToUnbindFromHierarchy.Test(i))
			{
				cigTrace(
					static_cast<ESeverity>(2),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40), static_cast<ETraceTag>(167) },
					"Missing Subscription",
					"Missing subscription listener for connection index $$",
					static_cast<unsigned int>(i));
			}
		}
	}
}

template <typename Functor>
void CReplicationModel::ApplyToViewsSkipInvalid(const CCigBitSet<1024>& viewBitSet, unsigned int eventFilter, Functor&& functor) const
{
	for (int i = viewBitSet.FindFirstSet(0); i < viewBitSet.Size(); i = viewBitSet.FindFirstSet(i + 1))
	{
		const SSubscription& subscription = m_subscriptionsArray[i];
		if (subscription.pListener && (subscription.events & eventFilter) != 0)
		{
			functor(subscription.pListener.get());
		}
	}
}

void CReplicationModel::BindChangeLayout(EReplicatedEntityHandle handle, CEntityComponentNetworkPtrWrapper pComp, CSerializedEntityLayout&& layout)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = ReplicatedEntityHandleToWeakPtr(handle);
	if (pRepEnt)
	{
		INetworkComponentPtr_NoSpawnChecks pNetworkComponent(pComp);
		CRY_ASSERT(pNetworkComponent);
		CRY_ASSERT(!pRepEnt->GetNetworkComponent());
		pRepEnt->SetNetworkComponent(pNetworkComponent);

		const bool wasLayoutFinal = pRepEnt->IsLayoutFinal();
		const SNetEntitySignature oldSignature = pRepEnt->GetSignature();
		const SNetEntitySignature signature(layout);

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
			"Bind Change Layout",
			"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, numToks=$$, numRMs=$$, numVars=$$, serverLayoutWasFinal=$$, oldServerLayout=$$, serverLayout=$$, clientLayout=$$",
			pRepEnt->GetEntityId(),
			pRepEnt->GetReplicatedEntityLookupId().m_index,
			pRepEnt->GetReplicatedEntityLookupId().m_salt,
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityClassCRC(),
			layout.m_tokensSize,
			layout.m_remoteMethodsSize,
			layout.m_variablesSize,
			wasLayoutFinal,
			oldSignature.m_serverLayoutHash,
			signature.m_serverLayoutHash,
			signature.m_clientLayoutHash);

		if (pRepEnt->IsPlayer() && (GetLocalHostType() == EHostType::GameServer || CNetwork::Get()->GetLocalClientPlayerId() == pRepEnt->GetEntityId()))
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
				"Bind Change Layout Player",
				"Bind Change Layout received for player  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cigTraceFld_uint("Flags", static_cast<unsigned int>(pRepEnt->GetFlags())),
				pRepEnt->GetParent() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
		}

		pRepEnt->ChangeLayout(SConnectionId::LocalGameConnectionId(), std::move(layout));
		pRepEnt->SetSignature(signature);
		pRepEnt->MarkLayoutServerAndClientFinal();

		if (pRepEnt->WriteDeferredAutoStowPolicy())
		{
			QueueToNetworkDirtyEntity(pRepEnt, 0x800u);
		}

		if (signature.m_serverLayoutHash == oldSignature.m_serverLayoutHash)
		{
			if (!wasLayoutFinal)
			{
				if (GetLocalHostType() == EHostType::Replicant)
				{
					ApplyToBoundViewsExcept(
						pRepEnt->GetBoundViews(),
						0x10u,
						SConnectionId::LocalGameConnectionId(),
						[pRepEnt](IReplicationView* pView)
						{
							pView->SendEntityLayoutFinal(pRepEnt);
						});
				}
				else if (GetLocalHostType() != EHostType::GameClient || pRepEnt->IsIndependentlyStreamable())
				{
					ApplyToBoundViewsExcept(
						pRepEnt->GetBoundViews(),
						0x10u,
						SConnectionId::LocalGameConnectionId(),
						[pRepEnt](IReplicationView* pView)
						{
							pView->SendEntityLayoutConfirmed(pRepEnt);
						});
				}
			}
		}
		else
		{
			if (wasLayoutFinal)
			{
				ApplyToBoundViewsExcept(
					pRepEnt->GetBoundViews(),
					0x10u,
					SConnectionId::LocalGameConnectionId(),
					[pRepEnt](IReplicationView* pView)
					{
						pView->SendEntityLayoutMismatch(pRepEnt);
					});
			}
			else if (GetLocalHostType() == EHostType::Replicant)
			{
				ApplyToBoundViewsExcept(
					pRepEnt->GetBoundViews(),
					0x10u,
					SConnectionId::LocalGameConnectionId(),
					[pRepEnt](IReplicationView* pView)
					{
						pView->SendEntityLayoutFinal(pRepEnt);
					});
			}
			else if (GetLocalHostType() != EHostType::GameClient || pRepEnt->IsIndependentlyStreamable())
			{
				ApplyToBoundViewsExcept(
					pRepEnt->GetBoundViews(),
					0x10u,
					SConnectionId::LocalGameConnectionId(),
					[pRepEnt](IReplicationView* pView)
					{
						pView->SendEntityLayoutChange(pRepEnt);
					});
			}
		}
	}
}

void CReplicationModel::AddAutoStowPolicyTimers(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entities)
{
	for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entities)
	{
		CTimeValue expiryTime;
		if (pRepEnt->OnFullyStreamedOut(expiryTime))
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(111) },
				"Auto Stow Timer Added",
				"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, policy=$$, delay=$$, nestedOverride=$$, overrideWhenAttached=$$, stowInventory=$$",
				pRepEnt->GetEntityId(),
				pRepEnt->GetReplicatedEntityLookupId().m_index,
				pRepEnt->GetReplicatedEntityLookupId().m_salt,
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				SSerializedMetaData<SAutoStowPolicy::EPolicy>::GetAsString(pRepEnt->GetAutoStowPolicy()->m_autoPolicy),
				pRepEnt->GetAutoStowPolicy()->m_delay.GetSeconds(),
				SSerializedMetaData<SAutoStowPolicy::EOverride>::GetAsString(pRepEnt->GetAutoStowPolicy()->m_nestedOverride),
				pRepEnt->GetAutoStowPolicy()->m_overrideWhenAttached,
				pRepEnt->GetAutoStowPolicy()->m_stowInventory);

			m_timer.AddTimer(
				expiryTime,
				[this, pRepEnt, traceId = STraceScope::GetTraceId()](CTimeValue queuedAsyncExpiryTime)
				{
					if (pRepEnt)
					{
						CCigBitSet<1024> expectedBoundViews;
						if (m_pEntityGraphView)
						{
							expectedBoundViews.Set(m_pEntityGraphView->GetConnectionId().GetIndex());
						}

						if (pRepEnt->GetBoundViews() == expectedBoundViews && pRepEnt->CheckAutoStowExpiryTime(queuedAsyncExpiryTime))
						{
							if (const SAutoStowPolicy* pAutoStowPolicy = pRepEnt->GetAutoStowPolicy())
							{
								STraceAutoScope traceScope(traceId);

								cigTrace(
									static_cast<ESeverity>(6),
									{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(111) },
									"Auto Stow Timer Expired",
									"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, policy=$$, delay=$$, nestedOverride=$$, overrideWhenAttached=$$, stowInventory=$$",
									pRepEnt->GetEntityId(),
									pRepEnt->GetReplicatedEntityLookupId().m_index,
									pRepEnt->GetReplicatedEntityLookupId().m_salt,
									pRepEnt->GetEntityClassName(),
									pRepEnt->GetEntityClassCRC(),
									SSerializedMetaData<SAutoStowPolicy::EPolicy>::GetAsString(pAutoStowPolicy->m_autoPolicy),
									pAutoStowPolicy->m_delay.GetSeconds(),
									SSerializedMetaData<SAutoStowPolicy::EOverride>::GetAsString(pAutoStowPolicy->m_nestedOverride),
									pAutoStowPolicy->m_overrideWhenAttached,
									pAutoStowPolicy->m_stowInventory);

								switch (pAutoStowPolicy->m_autoPolicy)
								{
								case SAutoStowPolicy::EPolicy::NONE:
								{
									cigTrace(
										static_cast<ESeverity>(4),
										{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
										"Auto Stow Timer",
										"Automated stow policy timer triggered with NONE policy - entity=$$",
										pRepEnt->GetEntityId());
									break;
								}
								case SAutoStowPolicy::EPolicy::AUTO_STOW:
								{
									SStowRequest stowRequest;
									stowRequest.inventoryId = pAutoStowPolicy->m_stowInventory;
									DoStow(pRepEnt, std::move(stowRequest), pRepEnt->GetEntityId());
									break;
								}
								case SAutoStowPolicy::EPolicy::AUTO_BURY:
								{
									DoBury(pRepEnt->GetEntityId(), pRepEnt);
									break;
								}
								default:
								{
									CryFatalError("unexpected automated stow policy in replicated entity %llu", pRepEnt->GetEntityId().m_value);
									break;
								}
								}
							}
						}
					}
				});
		}
	}
}

void CReplicationModel::EvictToZoneHost(CigPODWeakPtr<CReplicatedEntity> pRepEnt, CigPODWeakPtr<CReplicatedEntity> pEvictionZoneHostRepEnt)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CRY_ASSERT_MESSAGE(pRepEnt->IsReplicationRoot() && (!pRepEnt->IsUnstreamable() || gEnv->IsEditor()), "Illegal entity eviction");

	bool evictedThroughStreamingRoot = false;
	double streamingGroupRadius = pRepEnt->GetStreamingGroupRadius().Get();
	QuatTS_tpl<double> transform(IDENTITY);

	if (pRepEnt != pEvictionZoneHostRepEnt)
	{
		CigPODWeakPtr<CReplicatedEntity> pCurRepEnt = pRepEnt;
		do
		{
			transform = pCurRepEnt->GetTransform().Get() * transform;
			if (pCurRepEnt->IsStreamingRoot())
			{
				evictedThroughStreamingRoot = true;
				streamingGroupRadius = pCurRepEnt->GetStreamingGroupRadius().Get();
			}

			CRY_ASSERT_MESSAGE(pCurRepEnt->GetParent(), "Replicated entity has no parent - entityId=%llu", pCurRepEnt->GetEntityId().m_value);
			pCurRepEnt = pCurRepEnt->GetParent();
		}
		while (pCurRepEnt != pEvictionZoneHostRepEnt);
	}

	if (!std::isfinite(streamingGroupRadius) || streamingGroupRadius <= 0.0)
	{
		streamingGroupRadius = fabsf(CNetCVars::Get().net_streaming_radius_default);
	}

	SParentAndTransform parentAndTransform;
	CRY_ASSERT_MESSAGE(parentAndTransform.transform.Set(transform), "Tried to set invalid transform");
	parentAndTransform.parentId = pEvictionZoneHostRepEnt->GetEntityId();
	parentAndTransform.parentAttachId = 1186995890u;

	const CReplicatedEntity::SParentUpdateParams parentUpdateParams = { pEvictionZoneHostRepEnt, &parentAndTransform, CReplicatedEntity::s_parentAndTransformDirtyFlags, false };
	uint16_t updatedFlags = pRepEnt->UpdateParentChildRelation(SConnectionId(), parentUpdateParams, this);

	CRY_ASSERT(!evictedThroughStreamingRoot || pRepEnt->CanBeStreamingRoot());

	if (pRepEnt->IsStreamingRoot())
	{
		if (pRepEnt->SetStreamingGroupRadius(streamingGroupRadius))
		{
			updatedFlags |= 0x80u;
		}
	}

	if ((updatedFlags & 0x80u) != 0)
	{
		pRepEnt->UpdateStarHash(m_pStarHashService);
	}

	pRepEnt->UpdateDirtyPropertySequenceNumbers(SConnectionId(), updatedFlags, true);

	if (!pRepEnt->IsStreamingRoot() && evictedThroughStreamingRoot)
	{
		QueuePotentialViewBindChange(pRepEnt);
	}

	if (GetLocalHostType() == EHostType::GameServer)
	{
		QueueToNetworkDirtyEntity(pRepEnt, updatedFlags);
	}
}

CigPODWeakPtr<CReplicatedEntity> CReplicationModel::FindEvictionRoot(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (!pRepEnt)
	{
		return CigPODWeakPtr<CReplicatedEntity>();
	}

	CigPODWeakPtr<CReplicatedEntity> pEvictionZoneHostRepEnt = pRepEnt->GetParent();
	while (pEvictionZoneHostRepEnt && !(pEvictionZoneHostRepEnt->IsZoneHost() && !pEvictionZoneHostRepEnt->IsRemoving()))
	{
		pEvictionZoneHostRepEnt = pEvictionZoneHostRepEnt->GetParent();
	}

	CRY_ASSERT(pEvictionZoneHostRepEnt);
	return pEvictionZoneHostRepEnt;
}

void CReplicationModel::StreamingBindToViews_Impl(
	const std::vector<eastl::span<CigPODWeakPtr<CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<CReplicatedEntity>>>>& bindGroups,
	const CCigBitSet<1024>& fullBindSet)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (bindGroups.empty() || bindGroups[0].empty())
	{
		return;
	}

	const CigPODWeakPtr<const CReplicatedEntity> pGroupRoot = bindGroups[0][0];
	std::vector<CCigBitSet<1024>, TempAllocator<CCigBitSet<1024>>> groupViewBinds(bindGroups.size());
	unsigned int numViewsBound = 0;
	const unsigned int eventFilter = pGroupRoot->IsUnstreamable() ? 4u : 8u;

	ApplyToViews(fullBindSet, eventFilter, [this, &bindGroups, &groupViewBinds, &numViewsBound](IReplicationView* pListener)
	{
		const EHostType remoteHostType = pListener->GetRemoteHostType();
		std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> groupsToBind;
		std::vector<size_t, TempAllocator<size_t>> groupIndicesToBind;

		for (size_t groupIndex = 0; groupIndex < bindGroups.size(); ++groupIndex)
		{
			const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& group = bindGroups[groupIndex];
			const CigPODWeakPtr<const CReplicatedEntity> pFirstRepEnt = group[0];

			if (pFirstRepEnt->IsRemoving())
			{
				continue;
			}

			if ((pFirstRepEnt->IsForceServerStreamedIn() || pFirstRepEnt->IsForceStreamedOut() || pFirstRepEnt->IsForceStreamedIn()) && !pFirstRepEnt->IsRemoving())
			{
				if (pFirstRepEnt->GetBoundViews().Test(pListener->GetConnectionId().GetIndex()))
				{
					continue;
				}
			}

			if (remoteHostType == EHostType::GameClient)
			{
				if (pFirstRepEnt->IsPlayer() && pListener->GetClientPlayerEntityId() == pFirstRepEnt->GetEntityId())
				{
					if (pFirstRepEnt->TestBoundToView(pListener->GetConnectionId()))
					{
						continue;
					}
				}
				if (pFirstRepEnt->IsIndependentlyStreamable())
				{
					continue;
				}
			}

			groupsToBind.emplace_back(reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(group.data()), group.size());
			groupIndicesToBind.push_back(groupIndex);
		}

		if (pListener->Bind(groupsToBind))
		{
			for (const size_t groupIndex : groupIndicesToBind)
			{
				groupViewBinds[groupIndex].Set(pListener->GetConnectionId().GetIndex());
			}
			++numViewsBound;
		}
	});

	if (numViewsBound != 0)
	{
		int totalEntityCount = 0;
		for (size_t groupIndex = 0; groupIndex < bindGroups.size(); ++groupIndex)
		{
			const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& group = bindGroups[groupIndex];
			for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : group)
			{
				pRepEnt->AddBoundViews(groupViewBinds[groupIndex]);
			}
			totalEntityCount += static_cast<int>(group.size());
		}

		const char* rootType = nullptr;
		if (pGroupRoot->IsIndependentlyStreamable())
		{
			rootType = "Ind-streamable";
		}
		else
		{
			rootType = pGroupRoot->IsUnstreamable() ? "Unstreamable" : "Streamable";
		}
		CIG_PROFILE_APPEND_TAG_STRING("RootType: %s", rootType);
		CIG_PROFILE_APPEND_TAG_STRING("RootClass: %s (0x%x)", pGroupRoot->GetEntityClassName(), pGroupRoot->GetEntityClassCRC());
		CIG_PROFILE_APPEND_TAG_INTEGER("EntityCount: ", totalEntityCount);
		CIG_PROFILE_APPEND_TAG_INTEGER("ViewCount: ", numViewsBound);
	}
}

void CReplicationModel::StreamingUnbindFromViews_Impl(
	const std::vector<eastl::span<CigPODWeakPtr<CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<CReplicatedEntity>>>>& bindGroup,
	const CCigBitSet<1024>& unbindBitSet)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (bindGroup.empty() || bindGroup[0].empty())
	{
		return;
	}

	m_isProcessingUnbinds = true;
	const CigPODWeakPtr<const CReplicatedEntity> pGroupRoot = bindGroup[0][0];
	std::vector<CCigBitSet<1024>, TempAllocator<CCigBitSet<1024>>> groupViewUnbinds(bindGroup.size());
	unsigned int numViewsUnbound = 0;
	CCigBitSet<1024> visitedViews;

	ApplyToViews(unbindBitSet, ~0u, [this, &bindGroup, &groupViewUnbinds, &visitedViews, &numViewsUnbound](IReplicationView* pListener)
	{
		const EHostType remoteHostType = pListener->GetRemoteHostType();
		visitedViews.Set(pListener->GetConnectionId().GetIndex());

		std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> groupsToUnbind;
		std::vector<size_t, TempAllocator<size_t>> groupIndicesToUnbind;

		for (size_t groupIndex = 0; groupIndex < bindGroup.size(); ++groupIndex)
		{
			const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& group = bindGroup[groupIndex];
			if (remoteHostType == EHostType::GameClient)
			{
				const CigPODWeakPtr<const CReplicatedEntity> pFirstRepEnt = group[0];
				if (pFirstRepEnt->IsIndependentlyStreamable())
				{
					continue;
				}
				if (!pFirstRepEnt->TestBoundToView(pListener->GetConnectionId()))
				{
					continue;
				}
			}

			groupsToUnbind.emplace_back(reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(group.data()), group.size());
			groupIndicesToUnbind.push_back(groupIndex);
		}

		if (pListener->Unbind(groupsToUnbind))
		{
			for (const size_t groupIndex : groupIndicesToUnbind)
			{
				groupViewUnbinds[groupIndex].Set(pListener->GetConnectionId().GetIndex());
			}
			++numViewsUnbound;
		}
	});

	m_isProcessingUnbinds = false;
	const CCigBitSet<1024> missingViews = (~visitedViews) & unbindBitSet;
	int totalEntityCount = 0;

	for (size_t groupIndex = 0; groupIndex < bindGroup.size(); ++groupIndex)
	{
		const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& group = bindGroup[groupIndex];
		const CCigBitSet<1024> viewsUnbound = missingViews | groupViewUnbinds[groupIndex];
		const bool isLocalViewUnbound = viewsUnbound.Test(SConnectionId::LocalGameConnectionId().GetIndex());
		const CCigBitSet<1024> mask = ~viewsUnbound;

		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : group)
		{
			if (isLocalViewUnbound)
			{
				pRepEnt->SetNetworkComponent(INetworkComponentPtr_NoSpawnChecks());
			}

			pRepEnt->MaskBoundViews(mask);

			if (std::shared_ptr<IReplicationView> pAuthoritativeView = pRepEnt->GetAuthoritativeHost().lock())
			{
				if (viewsUnbound.Test(pAuthoritativeView->GetConnectionId().GetIndex()))
				{
					if (pRepEnt->IsPlayer())
					{
						TrackAuthorityChangeForPlayers(pRepEnt, pAuthoritativeView, nullptr);
					}
					SetEntityAuthoritativeHost(pRepEnt, std::weak_ptr<IReplicationView>());
					if (pRepEnt->IsFullyBoundToAnyServerView())
					{
						QueuePotentialAuthorityChanges(pRepEnt);
					}
				}
			}

			if (pRepEnt->IsIndependentlyStreamable() && IsFullyStreamedOut(pRepEnt))
			{
				pRepEnt->ResetLayoutFinal();
			}
		}

		totalEntityCount += static_cast<int>(group.size());
	}

	for (const SAbandonedTokens& abandonedToken : m_abandonedTokensQueue)
	{
		ReleaseAbandonedTokens(abandonedToken.m_nodeId, abandonedToken.m_pRepEnt);
	}
	m_abandonedTokensQueue.clear();

	const char* rootType = nullptr;
	if (pGroupRoot->IsIndependentlyStreamable())
	{
		rootType = "Ind-streamable";
	}
	else
	{
		rootType = pGroupRoot->IsUnstreamable() ? "Unstreamable" : "Streamable";
	}
	CIG_PROFILE_APPEND_TAG_STRING("RootType: %s", rootType);
	CIG_PROFILE_APPEND_TAG_STRING("RootClass: %s (0x%x)", pGroupRoot->GetEntityClassName(), pGroupRoot->GetEntityClassCRC());
	CIG_PROFILE_APPEND_TAG_INTEGER("EntityCount: ", totalEntityCount);
	CIG_PROFILE_APPEND_TAG_INTEGER("ViewCount: ", numViewsUnbound);
}

void CReplicationModel::ConvertSubHierarchyToBindGroup(
	CigPODWeakPtr<CReplicatedEntity> pRootRepEnt,
	std::vector<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>, TempAllocator<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>>>& outBindGroups,
	const CigFixedSizeFunction<32, 0, bool(CigPODWeakPtr<CReplicatedEntity>, CigPODWeakPtr<CReplicatedEntity>)>& predicate)
{
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> currentGroup;

	if (!predicate || predicate(pRootRepEnt, pRootRepEnt))
	{
		currentGroup.push_back(pRootRepEnt);
		pRootRepEnt->ForEachChildRecursive([&pRootRepEnt, &currentGroup, &outBindGroups, &predicate](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
		{
			if (predicate && !predicate(pRepEnt, pRootRepEnt))
			{
				return false;
			}
			if (pRepEnt != pRootRepEnt && pRepEnt->IsIndependentlyStreamable())
			{
				ConvertSubHierarchyToBindGroup(pRepEnt, outBindGroups, predicate);
				return false;
			}
			currentGroup.push_back(pRepEnt);
			return true;
		});
	}

	if (!currentGroup.empty())
	{
		outBindGroups.emplace_back(std::move(currentGroup));
	}
}

void CReplicationModel::StreamingBindToViews(
	CigPODWeakPtr<CReplicatedEntity> pBindRepEnt,
	const CCigBitSet<1024>& fullBindSet)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (!pBindRepEnt.IsValid() || fullBindSet.None())
	{
		return;
	}

	std::vector<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>, TempAllocator<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>>> rawGroup;
	ConvertSubHierarchyToBindGroup(
		pBindRepEnt,
		rawGroup,
		[](CigPODWeakPtr<CReplicatedEntity> pRepEnt, CigPODWeakPtr<CReplicatedEntity> pCurrentRoot) -> bool
		{
			if (pRepEnt->IsServerOnly() && !pRepEnt->IsForceStreamedIn())
			{
				return false;
			}
			if (pRepEnt->IsRemoving())
			{
				return false;
			}
			return !pRepEnt->IsStreamingRoot() || pRepEnt == pCurrentRoot;
		});

	std::vector<eastl::span<CigPODWeakPtr<CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<CReplicatedEntity>>>> bindGroup;
	for (std::vector<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>, TempAllocator<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>>>::reverse_iterator it = rawGroup.rbegin(); it != rawGroup.rend(); ++it)
	{
		bindGroup.emplace_back(it->data(), it->size());
	}

	if (!bindGroup.empty())
	{
		StreamingBindToViews_Impl(bindGroup, fullBindSet);
		if (CNetCVars::Get().net_debug_repeat_binds != 0)
		{
			CCigBitSet<1024> debugBindSet = fullBindSet;
			if (m_pEntityGraphView)
			{
				debugBindSet.Reset(m_pEntityGraphView->GetConnectionId().GetIndex());
			}
			for (unsigned int i = 0; i < CNetCVars::Get().net_debug_repeat_binds; ++i)
			{
				StreamingUnbindFromViews_Impl(bindGroup, debugBindSet);
				StreamingBindToViews_Impl(bindGroup, debugBindSet);
			}
		}
	}
}

void CReplicationModel::StreamingUnbindFromViews(
	CigPODWeakPtr<CReplicatedEntity> pUnbindRepEnt,
	const CCigBitSet<1024>& unbindBitSet)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (!pUnbindRepEnt.IsValid() || unbindBitSet.None())
	{
		return;
	}

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> evictingEntities;
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> policyEntities;
	std::vector<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>, TempAllocator<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>>> rawGroup;

	CCigBitSet<1024> mandatorySubscriptions;
	if (m_pEntityGraphView)
	{
		mandatorySubscriptions.Set(m_pEntityGraphView->GetConnectionId().GetIndex());
	}
	const bool isFullStreamOut = (pUnbindRepEnt->GetBoundViews() & (~unbindBitSet)) == mandatorySubscriptions;

	ConvertSubHierarchyToBindGroup(
		pUnbindRepEnt,
		rawGroup,
		[&policyEntities, &evictingEntities, &unbindBitSet, &isFullStreamOut](CigPODWeakPtr<CReplicatedEntity> pRepEnt, CigPODWeakPtr<CReplicatedEntity> pCurrentRoot) -> bool
		{
			if ((pRepEnt->GetBoundViews() & unbindBitSet).None())
			{
				CRY_ASSERT(pRepEnt->IsReplicationRoot());
				return false;
			}

			if ((pRepEnt->IsForceServerStreamedIn() || pRepEnt->IsForceStreamedOut() || pRepEnt->IsForceStreamedIn()) && !pRepEnt->IsRemoving())
			{
				evictingEntities.push_back(pRepEnt);
				return false;
			}

			if (isFullStreamOut)
			{
				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
					"Full Entity Streamout",
					"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, numToks=$$, numRMs=$$, numVars=$$, serverLayout=$$, clientLayout=$$",
					pRepEnt->GetEntityId(),
					pRepEnt->GetReplicatedEntityLookupId().GetIndex(),
					pRepEnt->GetReplicatedEntityLookupId().GetSalt(),
					pRepEnt->GetEntityClassName(),
					pRepEnt->GetEntityClassCRC(),
					pRepEnt->GetLayout().GetNumTokens(),
					pRepEnt->GetLayout().GetNumRemoteMethods(),
					pRepEnt->GetLayout().GetNumVariables(),
					pRepEnt->GetSignature().m_serverLayoutHash,
					pRepEnt->GetSignature().m_clientLayoutHash);

				if (pRepEnt->IsIndependentlyStreamable())
				{
					pRepEnt->RemoveModifiers(8);
				}
				else
				{
					pRepEnt->ResetLayoutFinal();
				}

				if (const SAutoStowPolicy* pAutoStowPolicy = pRepEnt->GetAutoStowPolicy();
					pAutoStowPolicy != nullptr && pAutoStowPolicy->m_autoPolicy != SAutoStowPolicy::EPolicy::NONE)
				{
					policyEntities.push_back(pRepEnt);
				}
			}

			return true;
		});

	std::vector<eastl::span<CigPODWeakPtr<CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<CReplicatedEntity>>>> unbindGroup;
	for (std::vector<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>, TempAllocator<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>>>::reverse_iterator it = rawGroup.rbegin(); it != rawGroup.rend(); ++it)
	{
		unbindGroup.emplace_back(it->data(), it->size());
	}

	if (!unbindGroup.empty() && !unbindGroup[0].empty())
	{
		const CigPODWeakPtr<CReplicatedEntity> pEvictionZoneHostRepEnt = FindEvictionRoot(pUnbindRepEnt);
		for (const CigPODWeakPtr<CReplicatedEntity> pRepEnt : evictingEntities)
		{
			CRY_ASSERT_MESSAGE(pRepEnt != pUnbindRepEnt, "Unbinding entity wants to evict itself");
			EvictToZoneHost(pRepEnt, pEvictionZoneHostRepEnt);
		}

		StreamingUnbindFromViews_Impl(unbindGroup, unbindBitSet);

		for (unsigned int i = 0; i < CNetCVars::Get().net_debug_repeat_unbinds; ++i)
		{
			StreamingBindToViews_Impl(unbindGroup, unbindBitSet);
			StreamingUnbindFromViews_Impl(unbindGroup, unbindBitSet);
		}

		AddAutoStowPolicyTimers(eastl::span<CigPODWeakPtr<CReplicatedEntity>>(policyEntities.data(), policyEntities.size()));
	}
}

uint16_t CReplicationModel::ReadEntitySnapshotUpdate(IReplicationView* pSourceView, CigPODWeakPtr<CReplicatedEntity> pRepEnt, CSerializedStreamReader& reader)
{
	if (pSourceView == nullptr)
	{
		return 0;
	}

	if (!pRepEnt.IsValid())
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
			"Rejected Entity",
			"Rejected entity update on missing entity.");
		return 0;
	}

	if (pRepEnt->IsMarkedForRemoval())
	{
		return 0;
	}

	if (!pRepEnt->IsLayoutFinal())
	{
		CRY_ASSERT_MESSAGE(false, "Snapshots cannot be read before the entity layout is final");
		return 0;
	}

	if (pSourceView->GetRemoteHostType() == EHostType::GameServer)
	{
		std::shared_ptr<IReplicationView> pAuthoritativeHost = pRepEnt->GetAuthoritativeHost().lock();
		if (pAuthoritativeHost != nullptr && pAuthoritativeHost.get() != pSourceView)
		{
			return 0;
		}
	}

	const bool modifierHasAuthority = (pRepEnt->GetAuthoritativeHost().lock().get() == pSourceView);
	const bool modifierIsReplicant = (pSourceView->GetRemoteHostType() == EHostType::Replicant);
	const CReplicatedEntity::SReadUpdateReturn readUpdateReturn = pRepEnt->ReadUpdate(
		pSourceView->GetConnectionId(),
		pSourceView->GetRemoteNetworkNodeId(),
		modifierHasAuthority,
		modifierIsReplicant,
		reader);

	uint16_t validatedDirtyFlags = readUpdateReturn.m_validatedDirtyFlags;
	if ((validatedDirtyFlags & 0x1E) != 0)
	{
		CigPODWeakPtr<CReplicatedEntity> pParentRepEnt;
		if ((validatedDirtyFlags & 0x10) != 0)
		{
			pParentRepEnt = CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(GetReplicatedEntity(readUpdateReturn.m_parentAndTransform.m_parentId));
		}
		else
		{
			pParentRepEnt = pRepEnt->GetParent();
		}

		if (pParentRepEnt.IsValid())
		{
			const CReplicatedEntity::SParentUpdateParams parentUpdateParams{ pParentRepEnt, &readUpdateReturn.m_parentAndTransform, validatedDirtyFlags, true };
			validatedDirtyFlags = pRepEnt->UpdateParentChildRelation(pSourceView->GetConnectionId(), parentUpdateParams, this);
			if ((validatedDirtyFlags & 0x10) != 0)
			{
				ParentChangedUpdateAuthority(pRepEnt, pParentRepEnt);
			}
		}
		else
		{
			validatedDirtyFlags &= static_cast<uint16_t>(~0x1Eu);
		}
	}

	if (!pRepEnt->IsQueuedPotentialViewBindChange() && (validatedDirtyFlags & 0x50) != 0)
	{
		QueuePotentialViewBindChange(pRepEnt);
	}

	if ((validatedDirtyFlags & 0xD3) != 0)
	{
		pRepEnt->UpdateStarHash(m_pStarHashService);
	}

	if (GetLocalHostType() == EHostType::Replicant)
	{
		QueueToNetworkDirtyEntity(pRepEnt, validatedDirtyFlags);
	}

	return validatedDirtyFlags;
}

void CReplicationModel::RecvBindBatchBegin(unsigned int batchId, const SConnectionId& connectionId)
{
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->RecvBindBatchBegin(
			batchId,
			connectionId,
			[this, batchId, connectionId]()
			{
				m_functorQueue.Push([this, batchId, connectionId]()
				{
					const SSubscription* pSubscription = GetSubscriptionByConnectionId(connectionId);
					if (pSubscription != nullptr)
					{
						++m_deferredFinalizeBatchCount;
						pSubscription->pListener->BindBatchAsyncSpawnsCompleted(batchId);
					}
				});
			});
	}
}

CigResult<CigPODWeakPtr<const CReplicatedEntity>, SDisconnectionInfo> CReplicationModel::RecvBindBatchAddBind(IReplicationView* pSourceView, EntityId entityId, unsigned int batchId, CSerializedStreamReader& reader)
{
	CigPODWeakPtr<CReplicatedEntity> pRepEnt = g_replicatedEntityAllocator.Allocate(
		entityId,
		pSourceView->weak_from_this(),
		pSourceView->GetConnectionId(),
		reader);

	CigPODWeakPtr<const CReplicatedEntity> pDuplicateRepEnt = m_replicatedEntityPtrsByEntityId.Insert(pRepEnt);
	if (pDuplicateRepEnt.IsValid())
	{
		CRY_ASSERT(pDuplicateRepEnt != pRepEnt);
		g_replicatedEntityAllocator.Deallocate(pRepEnt);
		return SDisconnectionInfo(
			30052,
			"Entity already bound - entityId=%llu, className=\"%s\", classCRC=%u, flags=0x%x",
			static_cast<uint64_t>(entityId),
			pDuplicateRepEnt->GetClassName(),
			pDuplicateRepEnt->GetEntityClassCRC(),
			static_cast<unsigned int>(pDuplicateRepEnt->GetFlags()));
	}

	CRY_ASSERT(pRepEnt->GetReplicatedEntityLookupId() == SReplicatedEntityLookupId::INVALID_LOOKUPID);
	const SReplicatedEntityLookupId lookupId = m_replicatedEntityLookupIdManager.Allocate();
	if (lookupId == SReplicatedEntityLookupId::INVALID_LOOKUPID)
	{
		STraceScope traceScope;
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
			"Failed to Register Replicated Entity (Remote Bind)",
			"Failed to register replicated entity - entityId=$$, className=$$, classCRC=$$, flags=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClassName()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt->GetEntityClassCRC()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags())));

		const SDisconnectionInfo disconnectionInfo(
			30007,
			"Failed to register entity - entityId=%llu, className=\"%s\", classCRC=%u, flags=0x%x",
			static_cast<uint64_t>(entityId),
			pRepEnt->GetClassName(),
			pRepEnt->GetEntityClassCRC(),
			static_cast<unsigned int>(pRepEnt->GetFlags()));

		m_replicatedEntityPtrsByEntityId.Erase(pRepEnt);
		g_replicatedEntityAllocator.Deallocate(pRepEnt);
		return disconnectionInfo;
	}

	pRepEnt->SetReplicatedEntityLookupId(lookupId);

	if (pRepEnt->GetEntityId() == EntityId(static_cast<uint64_t>(-4)))
	{
		m_pRootReplicatedEntity = pRepEnt;
	}
	else
	{
		CigPODWeakPtr<CReplicatedEntity> pParentRepEnt = CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(GetReplicatedEntity(pRepEnt->GetParentId()));
		if (pParentRepEnt.IsValid())
		{
			pRepEnt->SetParent(pParentRepEnt, false);
		}
		else if (pRepEnt->GetEntityId() != EntityId(static_cast<uint64_t>(-4)))
		{
			const SDisconnectionInfo disconnectionInfo(
				30008,
				"Entity missing bound parent - parentId=%llu, entityId = %llu, className =\"%s\", classCRC=%u, flags=0x%x",
				static_cast<uint64_t>(pRepEnt->GetParentId()),
				static_cast<uint64_t>(entityId),
				pRepEnt->GetClassName(),
				pRepEnt->GetEntityClassCRC(),
				static_cast<unsigned int>(pRepEnt->GetFlags()));

			m_replicatedEntityPtrsByEntityId.Erase(pRepEnt);
			g_replicatedEntityAllocator.Deallocate(pRepEnt);
			return disconnectionInfo;
		}
	}

	const SConnectionId sourceConnectionId = pSourceView->GetConnectionId();
	pRepEnt->SetBoundToView(sourceConnectionId);
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->RecvBindBatchAddBind(batchId, sourceConnectionId, pRepEnt);
	}

	return CigPODWeakPtr<const CReplicatedEntity>(pRepEnt);
}

void CReplicationModel::RecvBindBatchWaitingForAsyncSpawns(unsigned int batchId, const SConnectionId& connectionId)
{
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->RecvBindBatchWaitingForAsyncSpawns(batchId, connectionId);
	}
}

void CReplicationModel::RecvBindBatchAsyncSpawnsCompleted(std::shared_ptr<IReplicationView> pSourceView, CigPODWeakPtr<const CReplicatedEntity> pReplicationRoot)
{
	if (pSourceView->GetRemoteHostType() != EHostType::GameServer)
	{
		return;
	}

	CRY_ASSERT(pReplicationRoot);
	CRY_ASSERT(pReplicationRoot->IsReplicationRoot());

	CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pReplicationRoot)->SetFullyBoundServerView(pSourceView->GetConnectionId());

	if (m_pDGSAssignmentManager != nullptr)
	{
		BeginDGSAssignmentPhase();
		const std::shared_ptr<IReplicationView> pBestAuthority = m_pDGSAssignmentManager->GetBestAuthorityOnFullyStreamedIn(pReplicationRoot, pSourceView).lock();
		if (pBestAuthority != nullptr && pBestAuthority == pSourceView)
		{
			ChangeReplicatedEntityAuthority(pReplicationRoot, pSourceView, EAuthorityChangeBehavior::ReplicationGroupUpdate);
		}
		EndDGSAssignmentPhase();
		return;
	}

	if (!pReplicationRoot->HasAuthoritativeHost())
	{
		if (!pReplicationRoot->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
		{
			if (!pReplicationRoot->HasFlags(ENTITY_FLAG_INDEPENDENTLY_STREAMABLE) &&
				pReplicationRoot->GetEntityId() != EntityId(static_cast<uint64_t>(-4)) &&
				(m_pTerritoryManagerLegacy == nullptr || !m_pTerritoryManagerLegacy->ShouldAssignAuthority(pSourceView, pReplicationRoot)))
			{
				const CigPODWeakPtr<const CReplicatedEntity> pParentEnt = pReplicationRoot->GetParent();
				CRY_ASSERT_MESSAGE(pParentEnt->TestBoundToView(pSourceView->GetConnectionId()), "View is bound to replication root but not its parent");
				const std::shared_ptr<IReplicationView> pParentAuthority = pParentEnt->GetAuthoritativeHost().lock();
				if (pParentAuthority == nullptr || (pParentAuthority != pSourceView && (m_pTerritoryManagerLegacy != nullptr || !pReplicationRoot->IsAuthorityRoot())))
				{
					return;
				}
			}

			ChangeReplicatedEntityAuthority(pReplicationRoot, pSourceView, EAuthorityChangeBehavior::ReplicationGroupUpdate);
		}
		else if (CNetwork::s_pThis->AllowAuthoritativeUnstreamables())
		{
			ChangeReplicatedEntityAuthority(pReplicationRoot, pSourceView, EAuthorityChangeBehavior::ReplicationGroupUpdate);
		}
	}
}

bool CReplicationModel::RecvBindBatchAsyncSpawnsVerifyLayout(const EHostType hostType, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt)
{
	if (hostType == EHostType::GameClient ? pConstRepEnt->IsClientLayoutFinal() : pConstRepEnt->IsServerLayoutFinal())
	{
		return true;
	}

	const SNetEntitySignature& signature = pConstRepEnt->GetSignature();
	if (signature.m_clientLayoutHash != 0 && signature.m_serverLayoutHash != 0)
	{
		if (pConstRepEnt->HasFlags(ENTITY_FLAG_INDEPENDENTLY_STREAMABLE))
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
				"Verify Layout (Has Signature)",
				"serverLayout=$$ clientLayout=$$ entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				cigTraceFld_ulong<cigTraceFldDef_UInt>(signature.m_serverLayoutHash),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(signature.m_clientLayoutHash),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pConstRepEnt->GetEntityId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pConstRepEnt->GetReplicatedEntityLookupId().GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pConstRepEnt->GetReplicatedEntityLookupId().GetSalt()),
				cigTraceFld_text<cigTraceFldDef_Text>(pConstRepEnt->GetClassName()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pConstRepEnt->GetEntityClassCRC()));
		}

		CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pConstRepEnt)->SetLayoutFinal(hostType);
		return true;
	}

	if (hostType == EHostType::GameClient && !pConstRepEnt->IsServerLayoutFinal())
	{
		const ESeverity severity = pConstRepEnt->HasFlags(ENTITY_FLAG_MISSION_RESERVED)
			? static_cast<ESeverity>(3)
			: static_cast<ESeverity>(7);
		cigTrace(
			severity,
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
			"Verify Layout (No Signature)",
			"serverLayout=$$ clientLayout=$$ entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_ulong<cigTraceFldDef_UInt>(signature.m_serverLayoutHash),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(signature.m_clientLayoutHash),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pConstRepEnt->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pConstRepEnt->GetReplicatedEntityLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pConstRepEnt->GetReplicatedEntityLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pConstRepEnt->GetClassName()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pConstRepEnt->GetEntityClassCRC()));
		return true;
	}

	return false;
}

void CReplicationModel::RecvBindBatchEnd(unsigned int batchId, const SConnectionId& connectionId)
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

	const SSubscription* pSubscription = GetSubscriptionByConnectionId(connectionId);
	std::weak_ptr<IReplicationView> pGameViewWeak;
	if (pSubscription != nullptr)
	{
		pGameViewWeak = pSubscription->pListener;
	}

	--m_deferredFinalizeBatchCount;

	if (m_pGameContextProxy != nullptr)
	{
		CigFixedSizeFunction<32, 0, void(EReplicatedEntityHandle)> onAuthorityEstablishedCallback;
		if (GetLocalHostType() == EHostType::Replicant)
		{
			CRY_ASSERT(SConnectionId::LocalGameConnectionId() == connectionId);
			std::shared_ptr<IReplicationView> pGameView = pGameViewWeak.lock();
			onAuthorityEstablishedCallback = [this, pGameView](EReplicatedEntityHandle replicatedEntityHandle)
			{
				CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

				CigPODWeakPtr<const CReplicatedEntity> pRepEnt = CReplicatedEntity::FromHandle(replicatedEntityHandle);
				if (!pRepEnt.IsValid())
				{
					return;
				}

				CRY_ASSERT(!pRepEnt->HasAuthoritativeHost() || (pRepEnt->GetAuthoritativeHost().lock() == pGameView));
				CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRepEnt)->SetFullyBoundServerView(pGameView->GetConnectionId());

				if (!pRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE) || CNetwork::s_pThis->AllowAuthoritativeUnstreamables())
				{
					if (pRepEnt->HasFlags(ENTITY_FLAG_PLAYER))
					{
						TrackAuthorityChangeForPlayers(pRepEnt, pRepEnt->GetAuthoritativeHost().lock(), pGameView);
					}

					CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRepEnt)->SetAuthoritativeHost(pGameView);
					OnEntityAuthorityEstablished(pRepEnt);
					pGameView->SendChangeAuthority(eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(&pRepEnt, 1), true);
				}
			};
		}

		m_pGameContextProxy->RecvBindBatchEnd(batchId, connectionId, onAuthorityEstablishedCallback);
	}
}

void CReplicationModel::OnBindBatchCancel(unsigned int batchId, const SConnectionId& connectionId)
{
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->OnBindBatchCancel(batchId, connectionId);
	}
}

void CReplicationModel::RecvUnbindBatch(unsigned int batchId, const SConnectionId& connectionId, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& constEntitiesToUnbind)
{
	const eastl::span<CigPODWeakPtr<CReplicatedEntity>> entitiesToUnbind(
		const_cast<CigPODWeakPtr<CReplicatedEntity>*>(reinterpret_cast<const CigPODWeakPtr<CReplicatedEntity>*>(constEntitiesToUnbind.data())),
		constEntitiesToUnbind.size());

	if (!entitiesToUnbind.empty())
	{
		for (size_t i = entitiesToUnbind.size(); i > 0; --i)
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt = entitiesToUnbind[i - 1];
			if (pRepEnt.IsValid())
			{
				pRepEnt->ClearBoundToView(connectionId);
				pRepEnt->SetMarkedForRemoval();
			}
		}

		std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> evictingEntities;
		for (size_t i = entitiesToUnbind.size(); i > 0; --i)
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt = entitiesToUnbind[i - 1];
			if (pRepEnt.IsValid())
			{
				for (CigPODWeakPtr<CReplicatedEntity> pChildRepEnt : pRepEnt->GetChildren())
				{
					if (pChildRepEnt.IsValid() && !pChildRepEnt->IsMarkedForRemoval())
					{
						CRY_ASSERT(pChildRepEnt->IsReplicationRoot());
						evictingEntities.push_back(pChildRepEnt);
					}
				}
			}
		}

		CRY_ASSERT_MESSAGE(
			std::find_if(
				evictingEntities.begin(),
				evictingEntities.end(),
				[&entitiesToUnbind](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
				{
					return std::find(entitiesToUnbind.begin(), entitiesToUnbind.end(), pRepEnt) != entitiesToUnbind.end();
				}) == evictingEntities.end(),
			"Found an evicting entity that is also being removed");

		for (CigPODWeakPtr<CReplicatedEntity> pEvictingRepEnt : evictingEntities)
		{
			EvictToZoneHost(pEvictingRepEnt, FindEvictionRoot(pEvictingRepEnt));
		}

		if (m_pGameContextProxy != nullptr)
		{
			std::vector<SEntityRemovalRequest> removalRequests;
			removalRequests.reserve(entitiesToUnbind.size());
			for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entitiesToUnbind)
			{
				if (pRepEnt.IsValid())
				{
					removalRequests.push_back({ pRepEnt->GetEntityId(), pRepEnt->GetNetworkComponent() });
				}
			}

			m_pGameContextProxy->RecvUnbindBatch(std::move(removalRequests));
		}

		DestroyReplicatedEntities(entitiesToUnbind);
	}
}

void CReplicationModel::RecvChangeAuthorityBatch(std::shared_ptr<IReplicationView> pSourceView, bool shouldHaveAuthority, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicationRootsToChangeAuthority)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::GameServer);

	if (m_pGameContextProxy == nullptr)
	{
		return;
	}

	const SSubscription* pLocalSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
	const std::shared_ptr<IReplicationView> pLocalGameView = pLocalSubscription->pListener;
	const std::weak_ptr<IReplicationView> pAuthoritativeViewWeak = shouldHaveAuthority ? pLocalGameView : pSourceView;

	for (CigPODWeakPtr<const CReplicatedEntity> pRepRoot : replicationRootsToChangeAuthority)
	{
		CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRepRoot)->ForEachUntil<&CReplicatedEntity::IsReplicationRoot>(
			[pAuthoritativeViewWeak](CigPODWeakPtr<CReplicatedEntity> pRepEnt)
			{
				pRepEnt->SetAuthoritativeHost(pAuthoritativeViewWeak);
			});
	}

	m_pGameContextProxy->ChangeAuthorityReplicationGroups(
		replicationRootsToChangeAuthority,
		shouldHaveAuthority,
		GetLocalHostType() == EHostType::Replicant);
}

void CReplicationModel::PublishConsoleStatusBuffers(std::vector<SStatusBufferEntry>& statusBuffers) const
{
	if (gEnv->bDedicated)
	{
		const char* shardId = gEnv->m_sShardId[0] != '\0' ? gEnv->m_sShardId : "";
		CryStackStringT<char, 512> leftBuffer;
		leftBuffer.Format(
			"%s(%u) | srd: %s",
			SerializedMetaDataEnumLookupFromValue(
				static_cast<int64_t>(m_currentState),
				SSerializedMetaData<EContextViewState>::nameMap,
				static_cast<size_t>(EContextViewState::Count)),
			static_cast<unsigned int>(m_currentState),
			shardId);

		CryStackStringT<char, 512> rightBuffer;
		if (m_pEntityGraphView != nullptr)
		{
			const SEntityGraphServiceStats entityGraphStats = m_pEntityGraphView->m_pEntityGraphService->GetEntityGraphServiceStats();
			CryStackStringT<char, 512> entityGraphBuffer;
			entityGraphBuffer.Format("| EG s:%u b:%u ", entityGraphStats.m_numPendingStows, entityGraphStats.m_numPendingBuries);
			rightBuffer += entityGraphBuffer;
		}

		SNetworkPerformance netPerformance;
		gEnv->pNetwork->GetPerformanceStatistics(&netPerformance);

		SNetworkProfilingStats profilingStats;
		gEnv->pNetwork->ReadProfilingStatistics(&profilingStats);

		const cig::SMemoryDisplayFormat upRate = CNetwork::s_pThis->MemoryDisplayFormat(
			static_cast<double>(profilingStats.m_bandwidthStats.m_totalBitsPerSecondSent),
			cig::EMemoryDisplayUnit::Bits);
		const cig::SMemoryDisplayFormat dnRate = CNetwork::s_pThis->MemoryDisplayFormat(
			static_cast<double>(profilingStats.m_bandwidthStats.m_totalBitsPerSecondRecv),
			cig::EMemoryDisplayUnit::Bits);

		CryStackStringT<char, 512> rlBuffer;
		rlBuffer.Format(
			"| RL e:%zu t:%.2f s:%.2f up:%.2f%s%cps dn:%.2f%s%cps ch:%u/%zu (%u)",
			m_replicatedEntityPtrsByEntityId.Size(),
			static_cast<double>(gEnv->pTimer->TicksToSeconds(netPerformance.m_nNetworkThreadTime) * 1000.0f),
			static_cast<double>(netPerformance.m_fSleepTime * 1000.0f),
			upRate.m_value,
			upRate.m_prefix,
			upRate.m_unit,
			dnRate.m_value,
			dnRate.m_prefix,
			dnRate.m_unit,
			profilingStats.m_generalChannelStats.m_numChannelsInGame,
			profilingStats.m_channelStats.size(),
			profilingStats.m_generalChannelStats.m_numChannelsConnecting);
		rightBuffer += rlBuffer;

		statusBuffers.emplace_back(leftBuffer, rightBuffer);
	}
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationModel::CacheSolarSystemStreamingGroupRoots(const bool excludeServerOnly)
{
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> solarSysRepEnts = FindSolarSystemRoots();
	if (solarSysRepEnts.empty())
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41004, "%s", "Failed to find Solar System Root"));
	}

	const EEntityFlags exclusionEntityFlags = static_cast<EEntityFlags>(ENTITY_FLAG_INDEPENDENTLY_STREAMABLE | ENTITY_FLAG_FORCE_STREAM_OUT | (excludeServerOnly ? ENTITY_FLAG_SERVER_ONLY : ENTITY_FLAG_NONE));
	int parentStreamingGroupIndex = -1;
	std::vector<SStreamingGroupRootInfo>& streamingGroupRoots = m_unstreamableStreamingGroupRootCache.m_unstreamableStreamingGroupRoots;

	CigFixedSizeFunction<32, 0, bool(CigPODWeakPtr<CReplicatedEntity>)> iterateEntities = [exclusionEntityFlags, &parentStreamingGroupIndex, &streamingGroupRoots](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
	{
		if (pRepEnt->IsUnstreamable() && !pRepEnt->CheckFlagsAny(exclusionEntityFlags))
		{
			if (pRepEnt->IsStreamingRoot())
			{
				streamingGroupRoots.emplace_back(SStreamingGroupRootInfo{parentStreamingGroupIndex, -1, -1, 1, pRepEnt});
				return false;
			}
			else
			{
				if (parentStreamingGroupIndex >= 0)
				{
					++streamingGroupRoots[parentStreamingGroupIndex].m_numEntities;
				}
				return true;
			}
		}
		return false;
	};

	for (CigPODWeakPtr<CReplicatedEntity> pSolarSysRepEnt : solarSysRepEnts)
	{
		pSolarSysRepEnt->ForEachChildRecursive(iterateEntities);
	}

	for (size_t i = 0; i < streamingGroupRoots.size(); ++i)
	{
		parentStreamingGroupIndex = static_cast<int>(i);
		streamingGroupRoots[i].m_pReplicatedEntity->ForEachChildRecursive(iterateEntities);
	}

	for (int i = static_cast<int>(streamingGroupRoots.size()) - 1; i >= 0; --i)
	{
		SStreamingGroupRootInfo& groupRootInfo = streamingGroupRoots[i];
		if (groupRootInfo.m_parentStreamingGroupIndex < 0)
		{
			break;
		}
		SStreamingGroupRootInfo& parentGroupRootInfo = streamingGroupRoots[groupRootInfo.m_parentStreamingGroupIndex];
		if (parentGroupRootInfo.m_numEntities + groupRootInfo.m_numEntities <= CNetCVars::Get().net_unstreamable_binds_group_size)
		{
			groupRootInfo.m_nextSiblingStreamingGroupIndex = parentGroupRootInfo.m_firstChildStreamingGroupIndex;
			parentGroupRootInfo.m_firstChildStreamingGroupIndex = i;
			parentGroupRootInfo.m_numEntities += groupRootInfo.m_numEntities;
			groupRootInfo.m_numEntities = 0;
		}
	}

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
		"Cache Solar System Streaming Group Roots Finished",
		"Streaming group roots size: $$",
		cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(streamingGroupRoots.size()));

	for (const SStreamingGroupRootInfo& streamingGroupRoot : streamingGroupRoots)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
			"Cached Solar System Streaming Group Root",
			"Entity id: $$, Name: $$, Class: $$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(streamingGroupRoot.m_pReplicatedEntity->GetEntityId()),
			cigTraceFld_text<cigTraceFldDef_Name>(streamingGroupRoot.m_pReplicatedEntity->GetName()),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(streamingGroupRoot.m_pReplicatedEntity->GetEntityClassCRC()));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

void CReplicationModel::DestroyReplicatedEntities(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entities)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (!entities.empty())
	{
		if (CNetCVars::Get().net_debug_network_spawn_batch > 1 && !m_isDead)
		{
			cigFld::ContentList entityIdList(static_cast<int>(entities.size()));
			for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entities)
			{
				if (pRepEnt)
				{
					entityIdList.Add(cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()));
				}
			}
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(34) },
				"Destroy Replicated Entities",
				"Destroying $$ replicated entities",
				entities.size(),
				entityIdList);
		}

		UnregisterReplicatedEntities(entities);

		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entities)
		{
			if (pRepEnt)
			{
				if (pRepEnt->IsOrphanRoot())
				{
					CRY_ASSERT(!pRepEnt->GetParent());
					pRepEnt->ResetIsOrphanRoot();
					cig::phmap_adapter::flat_hash_map<EntityId, eastl::vector<SOrphanRejectionInfo, eastl::allocator>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator itr = m_orphanedEntitiesByMissingParentId.find(pRepEnt->GetParentId());
					CRY_ASSERT(itr != m_orphanedEntitiesByMissingParentId.end());
					if (itr != m_orphanedEntitiesByMissingParentId.end())
					{
						const bool found = stl::find_and_erase_if(itr->second, [pRepEnt](const SOrphanRejectionInfo& info) -> bool
						{
							return info.m_pOrphanRepEnt == pRepEnt;
						});
						CRY_ASSERT(found);
						if (itr->second.empty())
						{
							m_orphanedEntitiesByMissingParentId.erase(itr);
						}
					}
				}
				delete pRepEnt.get();
			}
		}
	}
}

void CReplicationModel::DestroyReplicatedEntityHierarchyNoEviction(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt)
{
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> removeList;
	CCigBitSet<1024> unbindBitSet;
	CigFixedSizeFunction<32, 0, bool(CigPODWeakPtr<CReplicatedEntity>)> pFunctor = [&removeList, &unbindBitSet](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
	{
		removeList.push_back(pRepEnt);
		unbindBitSet |= pRepEnt->GetBoundViews();
		pRepEnt->SetIsRemoving();
		return true;
	};
	pFunctor(pRootRepEnt);
	pRootRepEnt->ForEachChildRecursive(pFunctor);

	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>> entitiesToRemove = ConstCastReplicatedEntityWeakPtr(eastl::span<CigPODWeakPtr<CReplicatedEntity>>(removeList));
	ApplyToViews(unbindBitSet, 0xC, [entitiesToRemove](const std::shared_ptr<IReplicationView>& pView) -> void
	{
		pView->OnExternalEntityRemoval(entitiesToRemove);
	});

	const CCigBitSet<1024> mask = ~unbindBitSet;
	for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : removeList)
	{
		pRepEnt->MaskBoundViews(mask);
	}

	DestroyReplicatedEntities(eastl::span<CigPODWeakPtr<CReplicatedEntity>>(removeList));
}

CReplicationModel::SStowBuryDestroyListContext CReplicationModel::DestroyReplicatedEntityHierarchy(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, const bool isStow)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> stowEntities;
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> buryEntities;
	SStowBuryDestroyListContext stowBuryContext = GetReplicatedEntityHierarchySplitLists(pRootRepEnt, isStow, stowEntities, buryEntities);
	if (stowBuryContext.m_size != 0)
	{
		if (isStow)
		{
			if (pRootRepEnt->GetAutoStowPolicy() != nullptr)
			{
				CRY_ASSERT(gEnv->IsEditor() || (GetLocalHostType() == EHostType::Replicant));
				pRootRepEnt->SetAutoStowPolicy(SAutoStowPolicy(), true);
			}
		}

		for (CigPODWeakPtr<CReplicatedEntity> pStowRepEnt : stowEntities)
		{
			SStowRequest childStowRequest;
			childStowRequest.inventoryId = pStowRepEnt->GetAutoStowPolicy()->m_stowInventory;
			DoStow(pStowRepEnt, std::move(childStowRequest), pStowRepEnt->GetEntityId());
		}

		for (CigPODWeakPtr<CReplicatedEntity> pBuryRepEnt : buryEntities)
		{
			DoBury(pBuryRepEnt->GetEntityId(), pBuryRepEnt);
		}

		CRY_ASSERT(std::find_if(stowEntities.begin(), stowEntities.end(), [](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool { return !!pRepEnt; }) == stowEntities.end());
		CRY_ASSERT(std::find_if(buryEntities.begin(), buryEntities.end(), [](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool { return !!pRepEnt; }) == buryEntities.end());
	}
	return stowBuryContext;
}

CReplicationModel::SStowBuryDestroyListContext CReplicationModel::GetReplicatedEntityHierarchySplitLists(const CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, const bool isStow, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& stowEntities, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& buryEntities)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	SStowBuryDestroyListContext result{};
	if (pRootRepEnt)
	{
		result.pRootRepEnt = pRootRepEnt;
		result.m_index = static_cast<unsigned int>(m_replicatedEntityDestroyList.Size());

		CigFixedSizeFunction<64, 0, bool(const CigPODWeakPtr<CReplicatedEntity>)> gatherEntities = [this, pRootRepEnt, isStow, &stowEntities, &buryEntities, &result](const CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
		{
			if (pRepEnt->IsRemoving())
			{
				return false;
			}

			if (gEnv->IsEditor())
			{
				if ((pRepEnt->CheckFlagsAny(ENTITY_FLAG_EDITOR_UNREMOVABLE) || pRepEnt->CheckModifiersAny(0x200) || pRepEnt->GetForceStreamedInRefCount() != 0) && !pRepEnt->IsRemoving())
				{
					CryGUID entityGuid = CryGUID::Null();
					if (gEnv->pGame->GetGameToEditorInterface()->ResolveEntityGUIDQuery(pRepEnt->GetEntityId(), &entityGuid))
					{
						QueueEntityEviction(pRepEnt);
						return false;
					}
				}
			}

			if (pRepEnt == pRootRepEnt)
			{
				++result.m_size;
				QueueEntityDestroy(pRepEnt);
				return true;
			}

			if (!pRepEnt->IsPotentialEviction())
			{
				if (!pRepEnt->IsPlayer() && !pRepEnt->IsForceServerStreamedIn())
				{
					const SAutoStowPolicy* pAutoStowPolicy = pRepEnt->GetAutoStowPolicy();
					if (pAutoStowPolicy == nullptr)
					{
						++result.m_size;
						QueueEntityDestroy(pRepEnt);
						return true;
					}

					if (pRepEnt->GetParentAttachId() != 1186995890u && !pAutoStowPolicy->m_overrideWhenAttached)
					{
						++result.m_size;
						QueueEntityDestroy(pRepEnt);
						return true;
					}

					if (pAutoStowPolicy->m_nestedOverride != static_cast<SAutoStowPolicy::EOverride>(4))
					{
						if (!isStow)
						{
							++result.m_size;
							QueueEntityDestroy(pRepEnt);
							return true;
						}

						if (pAutoStowPolicy->m_nestedOverride != static_cast<SAutoStowPolicy::EOverride>(3))
						{
							if (pAutoStowPolicy->m_nestedOverride == static_cast<SAutoStowPolicy::EOverride>(2))
							{
								stowEntities.push_back(pRepEnt);
								return false;
							}
							else if (pAutoStowPolicy->m_nestedOverride == static_cast<SAutoStowPolicy::EOverride>(1))
							{
								buryEntities.push_back(pRepEnt);
								return false;
							}
							else
							{
								++result.m_size;
								QueueEntityDestroy(pRepEnt);
								return true;
							}
						}
					}
				}

				QueueEntityEviction(pRepEnt);
			}

			return false;
		};

		if (gatherEntities(pRootRepEnt))
		{
			pRootRepEnt->ForEachChildRecursive(gatherEntities);
		}
	}
	return result;
}

void CReplicationModel::QueueEntityEviction(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (pRepEnt && !pRepEnt->IsPotentialEviction())
	{
		pRepEnt->SetIsPotentialEviction();
		m_replicatedEntityEvictionList.PushBack(pRepEnt);
	}
}

void CReplicationModel::ProcessPotentialEvictions()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (!m_replicatedEntityEvictionList.Empty())
	{
		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : m_replicatedEntityEvictionList)
		{
			if (pRepEnt && !pRepEnt->IsRemoving() && pRepEnt->IsPotentialEviction())
			{
				pRepEnt->ResetIsPotentialEviction();
				CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pRepEnt->GetParent();
				if (pParentRepEnt)
				{
					if (pParentRepEnt->IsRemoving())
					{
						CigPODWeakPtr<CReplicatedEntity> pEvictionRoot = FindEvictionRoot(pRepEnt);
						EvictToZoneHost(pRepEnt, pEvictionRoot);
					}
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
						"Eviction Missing Parent",
						"A replicated entity should always have a parent unless it's the universe root entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
						cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(pRepEnt->GetReplicatedEntityLookupId().m_index),
						cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(pRepEnt->GetReplicatedEntityLookupId().m_salt),
						cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetEntityClassName()),
						cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(pRepEnt->GetEntityClassCRC()));
					QueueEntityDestroy(pRepEnt);
				}
			}
		}
		m_replicatedEntityEvictionList.Reset(0x13880u);
	}
}

void CReplicationModel::PrepareStowBury()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (!m_replicatedEntityDestroyList.Empty())
	{
		const CCigBitSet<1024> unbindBitSet = GetMandatorySubscriptionsBitSet();
		for (size_t i = 0; i < m_replicatedEntityDestroyList.Size(); ++i)
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt = m_replicatedEntityDestroyList[i];
			if (pRepEnt->IsReplicationRoot())
			{
				if (pRepEnt->GetAutoStowPolicy() != nullptr)
				{
					OnStowPolicyChanged(pRepEnt, SAutoStowPolicy());
				}
				QueueViewBindChange(pRepEnt, unbindBitSet);
			}
		}
	}
}

void CReplicationModel::QueueEntityDestroy(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		pRepEnt->AddModifiers(2);
		m_replicatedEntityDestroyList.PushBack(pRepEnt);
	}
}

void CReplicationModel::UnregisterReplicatedEntities(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entitiesToUnregister)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	const EHostType localHostType = GetLocalHostType();
	CReplicatedEntityStreamingMetrics& streamingMetrics = CReplicatedEntityStreamingMetrics::Get();
	for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entitiesToUnregister)
	{
		if (pRepEnt)
		{
			const SReplicatedEntityLookupId lookupId = pRepEnt->GetReplicatedEntityLookupId();
			if (lookupId != SReplicatedEntityLookupId::INVALID_LOOKUPID)
			{
				streamingMetrics.OnReplicatedEntityDestroyed(pRepEnt, localHostType);
				CRY_ASSERT(!pRepEnt->IsBoundToAnyView());
				pRepEnt->DestroyStarHash(m_pStarHashService);
				if (m_pRootReplicatedEntity == pRepEnt)
				{
					CRY_ASSERT(pRepEnt->IsUniverseRoot());
					m_pRootReplicatedEntity = nullptr;
				}
				if (pRepEnt->CheckModifiersAny(0x200))
				{
					pRepEnt->ForceStreamInEntity(this, GetNonConstReplicatedEntity(pRepEnt->GetParentId()), false);
				}
				if (pRepEnt->IsIndependentlyStreamable())
				{
					m_independentlyStreamables.erase(pRepEnt);
				}
				const EntityId entityId = pRepEnt->GetEntityId();
				CRY_ASSERT(entityId);
				if (pRepEnt->IsPlayer())
				{
					if (m_entitySubscriptionServiceClient)
					{
						m_entitySubscriptionServiceClient->OnPlayerRemovedFromReplicationLayer(pRepEnt);
					}
					if (m_missionServiceClient)
					{
						m_missionServiceClient->OnPlayerRemovedFromReplicationLayer(entityId);
					}
				}
				m_replicatedEntityLookupIdManager.Release(lookupId);
				pRepEnt->SetReplicatedEntityLookupId(SReplicatedEntityLookupId::INVALID_LOOKUPID);
			}
		}
	}
	m_replicatedEntityPtrsByEntityId.BatchErase(ConstCastReplicatedEntityWeakPtr(entitiesToUnregister));
}

void CReplicationModel::QueuePotentialAuthorityChanges(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (pRepEnt && !pRepEnt->CheckModifiersAny(0x1000))
	{
		CRY_ASSERT_MESSAGE(pRepEnt->IsReplicationRoot(), "Entity is not a replication, and will not have a valid fully bound connection bitset");
		pRepEnt->AddModifiers(0x1000);
		m_potentialAuthorityChanges.PushBack(pRepEnt);
	}
}

void CReplicationModel::ProcessPotentialAuthorityChanges()
{
	BeginDGSAssignmentPhase();

	for (size_t idx = 0; idx < m_potentialAuthorityChanges.Size(); ++idx)
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt = m_potentialAuthorityChanges[idx];
		if (!pRepEnt.IsValid())
		{
			continue;
		}

		pRepEnt->SetQueuedForPotentialAuthorityChange(false);

		if (pRepEnt->HasAuthoritativeHost())
		{
			continue;
		}

		std::shared_ptr<IReplicationView> pNewAuthoritativeView;
		if (m_pDGSAssignmentManager != nullptr)
		{
			pNewAuthoritativeView = m_pDGSAssignmentManager->GetBestAuthorityOnQueuedAuthorityChange(pRepEnt).lock();
		}
		else
		{
			const CCigBitSet<1024>* pFullyBoundServerViews = pRepEnt->GetFullyBoundServerViews();
			if (!pRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE) || CNetwork::Get()->AllowAuthoritativeUnstreamables())
			{
				if (m_pTerritoryManagerLegacy != nullptr)
				{
					pNewAuthoritativeView = m_pTerritoryManagerLegacy->GetTerritoryServerViewForEntity(pRepEnt).lock();
					if (pNewAuthoritativeView != nullptr && !pFullyBoundServerViews->Test(pNewAuthoritativeView->GetConnectionId().GetIndex()))
					{
						pNewAuthoritativeView.reset();
					}
				}

				if (pNewAuthoritativeView == nullptr && pRepEnt->GetEntityId() != EntityId(0xFFFFFFFFFFFFFFFCULL))
				{
					pNewAuthoritativeView = pRepEnt->GetParent()->GetAuthoritativeHost().lock();
					if (pNewAuthoritativeView != nullptr && !pFullyBoundServerViews->Test(pNewAuthoritativeView->GetConnectionId().GetIndex()))
					{
						pNewAuthoritativeView.reset();
					}
				}

				if (pNewAuthoritativeView == nullptr)
				{
					const unsigned int firstServerViewIndex = pFullyBoundServerViews->GetFirstSetBit();
					if (firstServerViewIndex < m_subscriptionsArray.size())
					{
						pNewAuthoritativeView = m_subscriptionsArray[firstServerViewIndex].pListener;
						CRY_ASSERT(pNewAuthoritativeView != nullptr, "New authoritative view should be valid if the index was present in the fully bound to server bitset");
					}
				}
			}
		}

		if (pNewAuthoritativeView != nullptr)
		{
			const EAuthorityChangeBehavior behavior = pRepEnt->IsAuthorityRoot()
				? EAuthorityChangeBehavior::AuthorityGroupUpdate
				: EAuthorityChangeBehavior::ReplicationGroupUpdate;
			ChangeReplicatedEntityAuthority(pRepEnt, pNewAuthoritativeView, behavior);
		}

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
			"Assign Authority",
			"Entity has been unbound from its current authority and has potentially been assigned a new authority. entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, parentId=$$, toConnectionId={$$,$$}, toNodeId=$$",
			pRepEnt->GetEntityId(),
			pRepEnt->GetLookupId().GetIndex(),
			pRepEnt->GetLookupId().GetSalt(),
			pRepEnt->GetClass()->m_name,
			pRepEnt->GetEntityClassCRC(),
			pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : EntityId(0),
			(pNewAuthoritativeView != nullptr ? pNewAuthoritativeView->GetConnectionId() : SConnectionId()).GetIndex(),
			(pNewAuthoritativeView != nullptr ? pNewAuthoritativeView->GetConnectionId() : SConnectionId()).GetSalt(),
			pNewAuthoritativeView != nullptr ? pNewAuthoritativeView->GetRemoteNetworkNodeId() : SNetworkNodeId());
	}

	EndDGSAssignmentPhase();
	m_potentialAuthorityChanges.Reset(0xC3500u);
}

void CReplicationModel::ParentChangedUpdateAuthority(CigPODWeakPtr<CReplicatedEntity> pRepEnt, CigPODWeakPtr<CReplicatedEntity> pNewParent)
{
	if (!gEnv->bIsService)
	{
		return;
	}

	if (gEnv->bDedicated)
	{
		if (!gEnv->bIsService && gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>().connect_to_hybrid != 0)
		{
			return;
		}
	}
	else if (!gEnv->bServer || !gEnv->bClient)
	{
		return;
	}

	if (pNewParent.IsValid() && pNewParent->IsQueuedForDestroy())
	{
		QueueEntityEviction(pRepEnt);
	}

	if (m_pTerritoryManagerLegacy != nullptr || m_pDGSAssignmentManager != nullptr)
	{
		std::weak_ptr<IReplicationView> pNewAuthorityWeak = pNewParent->GetAuthoritativeHost();
		if (m_pDGSAssignmentManager != nullptr)
		{
			pNewAuthorityWeak = m_pDGSAssignmentManager->GetBestAuthorityOnParentChange(pRepEnt);
		}
		else if (pRepEnt->CanBeStreamingRoot())
		{
			if (m_pTerritoryManagerLegacy != nullptr)
			{
				pNewAuthorityWeak = m_pTerritoryManagerLegacy->GetTerritoryServerViewForEntity(pNewParent);
			}
			else if (!CNetwork::Get()->AllowAuthoritativeUnstreamables())
			{
				CRY_ASSERT(CNetwork::Get()->AllowAuthoritativeUnstreamables(), "Trying to assign authority from an unstreamable but authoritative unstreamables are not allowed");
			}
		}

		ChangeReplicatedEntityAuthority(pRepEnt, pNewAuthorityWeak.lock(), EAuthorityChangeBehavior::ParentChangeUpdate);
	}
}

void CReplicationModel::ChangeReplicatedEntityAuthority(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, std::shared_ptr<IReplicationView> pNewAuthority, EAuthorityChangeBehavior behavior)
{
	if (!pConstRepEnt.IsValid())
	{
		return;
	}

	std::shared_ptr<IReplicationView> pCurrentAuthority = pConstRepEnt->GetAuthoritativeHost().lock();
	if (pCurrentAuthority == pNewAuthority)
	{
		return;
	}

	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> entitiesToChangeAuthority;

	const CigFixedSizeFunction<64, 0, bool(CigPODWeakPtr<CReplicatedEntity>)> updateAuthority =
		[this, pCurrentAuthority, pNewAuthority, &entitiesToChangeAuthority, behavior](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
		{
			const bool hadAuthoritativeHost = pRepEnt->HasAuthoritativeHost();
			CRY_ASSERT(pRepEnt->GetAuthoritativeHost().lock() == pCurrentAuthority);

			if (pRepEnt->IsReplicationRoot())
			{
				if (behavior == EAuthorityChangeBehavior::ParentChangeUpdate)
				{
					if (!hadAuthoritativeHost)
					{
						return false;
					}

					if (pNewAuthority != nullptr && !pNewAuthority->CanTakeAuthority(pRepEnt))
					{
						return false;
					}
				}

				if (pRepEnt->HasFlags(ENTITY_FLAG_PLAYER) || pRepEnt->GetEntityClassCRC() == m_config->m_trackedAuthorityChangeClassCRC)
				{
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
						"Tracked Authority Change",
						"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, parentId=$$, fromConnectionId={$$,$$}, fromNodeId=$$, toConnectionId={$$,$$}, toNodeId=$$",
						pRepEnt->GetEntityId(),
						pRepEnt->GetLookupId().GetIndex(),
						pRepEnt->GetLookupId().GetSalt(),
						pRepEnt->GetClass()->m_name,
						pRepEnt->GetEntityClassCRC(),
						pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : EntityId(0),
						(pCurrentAuthority != nullptr ? pCurrentAuthority->GetConnectionId() : SConnectionId()).GetIndex(),
						(pCurrentAuthority != nullptr ? pCurrentAuthority->GetConnectionId() : SConnectionId()).GetSalt(),
						pCurrentAuthority != nullptr ? pCurrentAuthority->GetRemoteNetworkNodeId() : SNetworkNodeId(),
						(pNewAuthority != nullptr ? pNewAuthority->GetConnectionId() : SConnectionId()).GetIndex(),
						(pNewAuthority != nullptr ? pNewAuthority->GetConnectionId() : SConnectionId()).GetSalt(),
						pNewAuthority != nullptr ? pNewAuthority->GetRemoteNetworkNodeId() : SNetworkNodeId());
				}

				if (pRepEnt->HasFlags(ENTITY_FLAG_PLAYER))
				{
					if (pNewAuthority != nullptr)
					{
						SendBlockGameSimulationResume(pRepEnt);
					}
					else
					{
						SendBlockGameSimulationPause(pRepEnt);
					}

					TrackAuthorityChangeForPlayers(pRepEnt, pCurrentAuthority, pNewAuthority);
				}
			}
			else
			{
				if (pNewAuthority != nullptr)
				{
					CRY_ASSERT(pRepEnt->TestBoundToView(pNewAuthority->GetConnectionId()));
				}
			}

			SetEntityAuthoritativeHost(pRepEnt, pNewAuthority);

			if (m_pTerritoryManagerLegacy != nullptr || m_pDGSAssignmentManager != nullptr)
			{
				if (pRepEnt->IsForceStreamedInAndActive())
				{
					QueueViewBindChange(pRepEnt, pRepEnt->GetBoundViews());
				}
			}

			if (!hadAuthoritativeHost && pNewAuthority != nullptr)
			{
				OnEntityAuthorityEstablished(pRepEnt);
			}

			entitiesToChangeAuthority.push_back(pRepEnt);
			return true;
		};

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
	switch (behavior)
	{
	case EAuthorityChangeBehavior::ParentChangeUpdate:
		if (updateAuthority(pRepEnt))
		{
			pRepEnt->ForEachChildRecursive(updateAuthority);
		}
		break;
	case EAuthorityChangeBehavior::AuthorityGroupUpdate:
		pRepEnt->ForEachUntil<&CReplicatedEntity::IsAuthorityRoot>(updateAuthority);
		break;
	case EAuthorityChangeBehavior::ReplicationGroupUpdate:
		pRepEnt->ForEachUntil<&CReplicatedEntity::IsReplicationRoot>(updateAuthority);
		break;
	default:
		CRY_ASSERT(false, "Unexpected authority change behavior");
		break;
	}

	if (!entitiesToChangeAuthority.empty())
	{
		if (pCurrentAuthority != nullptr)
		{
			pCurrentAuthority->SendChangeAuthority(entitiesToChangeAuthority, false);
		}
		if (pNewAuthority != nullptr)
		{
			pNewAuthority->SendChangeAuthority(entitiesToChangeAuthority, true);
		}
	}
}

void CReplicationModel::SetEntityAuthoritativeHost(CigPODWeakPtr<CReplicatedEntity> pRepEnt, std::weak_ptr<IReplicationView> pAuthorityView)
{
	pRepEnt->SetAuthoritativeHost(pAuthorityView);

	if (pRepEnt->HasFlags(ENTITY_FLAG_PLAYER) && GetLocalHostType() == EHostType::Replicant)
	{
		const std::unordered_map<EntityId, unsigned int>::const_iterator it = m_subscriptionsPlayerMap.find(pRepEnt->GetEntityId());
		if (it != m_subscriptionsPlayerMap.end())
		{
			const unsigned int playerIndex = it->second;
			const std::shared_ptr<IReplicationView> pLockedAuthority = pAuthorityView.lock();
			m_authorityMappingArray[playerIndex] = pLockedAuthority != nullptr ? pLockedAuthority->GetConnectionId().GetIndex() : playerIndex;
		}
	}
}

void CReplicationModel::QueueViewTickEstablisher(std::weak_ptr<IReplicationView> pListenerWeak)
{
	m_establisherQueue.Push(
		[this, pListenerWeak = std::move(pListenerWeak)]()
		{
			if (const std::shared_ptr<IReplicationView> pListener = pListenerWeak.lock())
			{
				const CigResult<EContextEstablisherTickResult, SDisconnectionInfo> tickResult = pListener->TickEstablisher();
				if (tickResult)
				{
					if (tickResult.GetSuccess() == EContextEstablisherTickResult::Blocked)
					{
						QueueViewTickEstablisher(pListenerWeak);
					}
				}
				else if ((pListener->GetReplicationViewEvents() & 0x80) == 0)
				{
					pListener->Disconnect(std::move(const_cast<SDisconnectionInfo&>(tickResult.GetError())));
				}
				else
				{
					OnDisconnection(tickResult.GetError());
				}
			}
		});
}

void CReplicationModel::QueueModelTickEstablisher()
{
	m_establisherQueue.Push(
		[this]()
		{
			if (m_pEstablisher != nullptr)
			{
				const CigResult<EContextEstablisherTickResult, SDisconnectionInfo> tickResult = m_pEstablisher->StepTo(eCVS_InGame);
				if (!tickResult)
				{
					if (gEnv->bDedicated)
					{
						const int cause = tickResult.GetError().m_cause;
						gEnv->pSystem->Quit(SDisconnectionInfo(cause, tickResult.GetError().m_debugReason), -cause);
						CryFatalError("Quit should not return");
					}
					else
					{
						OnDisconnection(tickResult.GetError());
					}
				}
				else
				{
					switch (tickResult.GetSuccess())
					{
					case EContextEstablisherTickResult::Blocked:
						QueueModelTickEstablisher();
						break;
					case EContextEstablisherTickResult::Done:
						m_pEstablisher.reset();
						break;
					default:
						CryFatalError("Unhandled return value");
						break;
					}
				}
			}
		});
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationModel::ViewBindRootUnstreamables(IReplicationView* pListener, bool excludeServerOnly)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber! [File: %s Line: %d Function: %s] ", __FILE__, __LINE__, __FUNCTION__);

	if (!m_pRootReplicatedEntity.IsValid())
	{
		return SDisconnectionInfo(41005, "%s", "Failed to find Root Replicated Entity");
	}

	const SConnectionId connectionId = pListener->GetConnectionId();
	if (m_pRootReplicatedEntity->TestBoundToView(connectionId))
	{
		return IContextEstablishTask::EResult::Finished;
	}

	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> bindingEntities;
	bindingEntities.push_back(m_pRootReplicatedEntity);

	const unsigned int exclusionEntityFlags = ENTITY_FLAG_INDEPENDENTLY_STREAMABLE | ENTITY_FLAG_FORCE_STREAM_OUT | (excludeServerOnly ? ENTITY_FLAG_SERVER_ONLY : 0);
	m_pRootReplicatedEntity->ForEachChildRecursive(
		[exclusionEntityFlags, connectionId, &bindingEntities](CigPODWeakPtr<CReplicatedEntity> pChildRepEnt) -> bool
		{
			if (!pChildRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
			{
				return false;
			}
			if (pChildRepEnt->HasFlags(exclusionEntityFlags))
			{
				return false;
			}
			if (pChildRepEnt->TestBoundToView(connectionId))
			{
				return false;
			}
			if (pChildRepEnt->GetEntityClassCRC() == 0x479C0D1Du)
			{
				return false;
			}

			bindingEntities.push_back(pChildRepEnt);
			return true;
		});

	if (!pListener->Bind(bindingEntities))
	{
		return SDisconnectionInfo(41006, "%s", "Failed to bind unstreamable entities");
	}

	for (CigPODWeakPtr<const CReplicatedEntity> pBoundRepEnt : bindingEntities)
	{
		const_pointer_cast<CReplicatedEntity>(pBoundRepEnt)->SetBoundToView(connectionId);
	}

	return IContextEstablishTask::EResult::Finished;
}

std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> CReplicationModel::FindSolarSystemRoots()
{
	CIG_PROFILE_FUNCTION();

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> solarSysRepEnts;
	if (m_pRootReplicatedEntity.IsValid())
	{
		m_pRootReplicatedEntity->ForEachChildRecursive(
			[&solarSysRepEnts](CigPODWeakPtr<CReplicatedEntity> pChildRepEnt) -> bool
			{
				if (!pChildRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
				{
					return false;
				}
				if (pChildRepEnt->HasFlags(ENTITY_FLAG_FORCE_STREAM_OUT | ENTITY_FLAG_SERVER_ONLY | ENTITY_FLAG_INDEPENDENTLY_STREAMABLE))
				{
					return false;
				}
				if (pChildRepEnt->GetEntityClassCRC() == 0x479C0D1Du)
				{
					solarSysRepEnts.push_back(pChildRepEnt);
					return false;
				}

				return true;
			});
	}

	return solarSysRepEnts;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationModel::ViewBindSolarSystemRoot(IReplicationView* pListener, bool excludeServerOnly)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber! [File: %s Line: %d Function: %s] ", __FILE__, __LINE__, __FUNCTION__);

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> solarSystemRoots = FindSolarSystemRoots();
	if (solarSystemRoots.empty())
	{
		return SDisconnectionInfo(41004, "%s", "Failed to find Solar System Root");
	}

	for (CigPODWeakPtr<CReplicatedEntity> pSolarSystemRoot : solarSystemRoots)
	{
		const SConnectionId connectionId = pListener->GetConnectionId();
		if (pSolarSystemRoot->TestBoundToView(connectionId))
		{
			continue;
		}

		std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> bindingEntities;
		bindingEntities.push_back(pSolarSystemRoot);

		const unsigned int exclusionEntityFlags = ENTITY_FLAG_INDEPENDENTLY_STREAMABLE | ENTITY_FLAG_FORCE_STREAM_OUT | (excludeServerOnly ? ENTITY_FLAG_SERVER_ONLY : 0);
		pSolarSystemRoot->ForEachChildRecursive(
			[exclusionEntityFlags, connectionId, &bindingEntities](CigPODWeakPtr<CReplicatedEntity> pChildRepEnt) -> bool
			{
				if ((pChildRepEnt->GetModifiers() & 0x800u) != 0)
				{
					return false;
				}
				if (pChildRepEnt->HasFlags(exclusionEntityFlags))
				{
					return false;
				}
				if (pChildRepEnt->TestBoundToView(connectionId))
				{
					return false;
				}

				bindingEntities.push_back(pChildRepEnt);
				return true;
			});

		if (!pListener->Bind(bindingEntities))
		{
			return SDisconnectionInfo(41007, "%s", "Failed to bind Solar System Root entities");
		}

		for (CigPODWeakPtr<const CReplicatedEntity> pBoundRepEnt : bindingEntities)
		{
			const_pointer_cast<CReplicatedEntity>(pBoundRepEnt)->SetBoundToView(connectionId);
		}
	}

	return IContextEstablishTask::EResult::Finished;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationModel::ViewBindSolarSystemUnstreamables(IReplicationView* pView, bool excludeServerOnly)
{
	CIG_PROFILE_SCOPE("CReplicationModel::ViewBindSolarSystemUnstreamables");
	CRY_ASSERT_MESSAGE(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber! [File: %s Line: %d Function: %s] ", __FILE__, __LINE__, __FUNCTION__);

	const SConnectionId connectionId = pView->GetConnectionId();
	SStreamingGroupRootCache& cache = m_unstreamableStreamingGroupRootCache;
	SStreamingGroupRootCacheReadInfo& readInfo = cache.m_readInfo[connectionId.GetIndex()];

	const unsigned int exclusionEntityFlags = ENTITY_FLAG_INDEPENDENTLY_STREAMABLE | ENTITY_FLAG_FORCE_STREAM_OUT | (excludeServerOnly ? ENTITY_FLAG_SERVER_ONLY : 0);
	std::vector<SStreamingGroupRootInfo>& streamingGroupRoots = cache.m_unstreamableStreamingGroupRoots;
	std::vector<CigPODWeakPtr<CReplicatedEntity>>& bindingEntities = readInfo.m_bindingEntities;

	CigFixedSizeFunction<32, 0, void(const SStreamingGroupRootInfo&)> bindStreamingInfo;
	bindStreamingInfo = [&bindStreamingInfo, exclusionEntityFlags, connectionId, &streamingGroupRoots, &bindingEntities](const SStreamingGroupRootInfo& info)
	{
		CigPODWeakPtr<CReplicatedEntity> pStreamingGroupRootRepEnt = info.m_pReplicatedEntity;
		CRY_ASSERT(!pStreamingGroupRootRepEnt->TestBoundToView(connectionId));
		bindingEntities.push_back(pStreamingGroupRootRepEnt);

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
			"View Bind Solar System Unstreamables Add Streaming Group Root",
			"BindStreamingInfo :: Adding streaming group root. Connection Id: $$, Root: $$",
			connectionId.GetIndex(),
			pStreamingGroupRootRepEnt->GetEntityId());

		pStreamingGroupRootRepEnt->ForEachChildRecursive(
			[exclusionEntityFlags, connectionId, &bindingEntities, pStreamingGroupRootRepEnt](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
			{
				if (!pRepEnt.IsValid())
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
						"ViewBindSolarSystemUnstreamablesInvalidChild",
						"BindStreamingInfo :: Adding child to root. Connection Id: $$, Root: $$",
						connectionId.GetIndex(),
						pStreamingGroupRootRepEnt->GetEntityId());
					return false;
				}

				if (pRepEnt->IsStreamingRoot())
				{
					return false;
				}

				if ((pRepEnt->GetFlags() & exclusionEntityFlags) != 0)
				{
					return false;
				}

				CRY_ASSERT(!pRepEnt->TestBoundToView(connectionId));
				bindingEntities.push_back(pRepEnt);

				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
					"View Bind Solar System Unstreamables Add Child To Root",
					"BindStreamingInfo :: Adding child to root. Connection Id: $$, Root: $$, Child: $$, Group root: $$",
					connectionId.GetIndex(),
					pStreamingGroupRootRepEnt->GetEntityId(),
					pRepEnt->GetEntityId(),
					pRepEnt->IsStreamingRoot());

				return true;
			});

		if (info.m_firstChildStreamingGroupIndex >= 0)
		{
			bindStreamingInfo(streamingGroupRoots[info.m_firstChildStreamingGroupIndex]);
		}

		if (info.m_nextSiblingStreamingGroupIndex >= 0)
		{
			bindStreamingInfo(streamingGroupRoots[info.m_nextSiblingStreamingGroupIndex]);
		}
	};

	const CTimeValue& readTimeslice = cache.m_readTimeslice;

	cigTrace(
		static_cast<ESeverity>(7),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
		"View Bind Solar System Unstreamables Start",
		"Connection Id: $$, Streaming group roots size: $$, Current start index: $$",
		connectionId.GetIndex(),
		cache.m_unstreamableStreamingGroupRoots.size(),
		static_cast<uint64_t>(readInfo.m_lastStreamingGroupRootIndex));

	const CTimeValue startTime = gEnv->pTimer->GetAsyncTime();

	for (unsigned int rootIndex = readInfo.m_lastStreamingGroupRootIndex; rootIndex < cache.m_unstreamableStreamingGroupRoots.size(); ++rootIndex)
	{
		const SStreamingGroupRootInfo& rootInfo = cache.m_unstreamableStreamingGroupRoots[rootIndex];
		if (rootInfo.m_pReplicatedEntity.IsValid())
		{
			if (rootInfo.m_numEntities != 0)
			{
				const CTimeValue currentTime = gEnv->pTimer->GetAsyncTime();
				if (currentTime >= startTime + readTimeslice)
				{
					readInfo.m_totalWorkTime += currentTime - startTime;
					++readInfo.m_numFrames;

					cigTrace(
						static_cast<ESeverity>(7),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
						"View Bind Solar System Unstreamables Frame Finished",
						"Finished for this frame. Connection Id: $$, Num processed: $$, Took: $$",
						connectionId.GetIndex(),
						static_cast<uint64_t>(rootIndex - readInfo.m_lastStreamingGroupRootIndex),
						static_cast<float>((currentTime - startTime).GetSecondsAsDouble() * 1000.0));

					readInfo.m_lastStreamingGroupRootIndex = rootIndex;
					return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
				}

				bindStreamingInfo(rootInfo);

				if (readInfo.m_bindingEntities.size() > static_cast<size_t>(CNetCVars::Get().net_unstreamable_binds_group_size)
					|| readInfo.m_lastParentStreamingGroupIndex != rootInfo.m_parentStreamingGroupIndex)
				{
					std::vector<uint64_t>& entityBatch = readInfo.m_entityBatches.emplace_back();

					cigTrace(
						static_cast<ESeverity>(7),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
						"View Bind Solar System Unstreamables Batch",
						"Batch :: Connection Id: $$, Batch size: $$, Batch Id: $$",
						connectionId.GetIndex(),
						readInfo.m_bindingEntities.size(),
						static_cast<unsigned int>(readInfo.m_entityBatches.size()));

					if (!pView->Bind(eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(readInfo.m_bindingEntities.data()), readInfo.m_bindingEntities.size())))
					{
						return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41008, "%s", "Failed to bind entities"));
					}

					for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : readInfo.m_bindingEntities)
					{
						if (pRepEnt.IsValid())
						{
							pRepEnt->SetBoundToView(connectionId);
							entityBatch.push_back(pRepEnt->GetEntityId().m_value);

							cigTrace(
								static_cast<ESeverity>(7),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
								"View Bind Solar System Unstreamables Batch Bind",
								"Binding entity :: Connection Id: $$, Entity id: $$, Flags: $$, Not streamable: $$, Independently streamable: $$, Server only: $$",
								connectionId.GetIndex(),
								pRepEnt->GetEntityId(),
								static_cast<unsigned int>(pRepEnt->GetFlags()),
								cigTraceFld_boolean("Unstreamable", pRepEnt->IsUnstreamable()),
								cigTraceFld_boolean("Independent", pRepEnt->IsIndependentlyStreamable()),
								cigTraceFld_boolean("ServerOnly", pRepEnt->IsServerOnly()));
						}
					}

					readInfo.m_bindingEntities.clear();
					readInfo.m_lastParentStreamingGroupIndex = rootInfo.m_parentStreamingGroupIndex;
				}
			}
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
				"ViewBindSolarSystemUnstreamablesInvalidRoot",
				"Invalid root replicated entity. Connection Id: $$, Streaming group root index: $$",
				connectionId.GetIndex(),
				static_cast<uint64_t>(rootIndex));
		}
	}

	if (!readInfo.m_bindingEntities.empty())
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
			"View Bind Solar System Unstreamables Remaining Entities",
			"Remaining entities :: Connection Id: $$, Size: $$",
			connectionId.GetIndex(),
			readInfo.m_bindingEntities.size());

		if (!pView->Bind(eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(readInfo.m_bindingEntities.data()), readInfo.m_bindingEntities.size())))
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41008, "%s", "Failed to bind remaining entities"));
		}

		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : readInfo.m_bindingEntities)
		{
			if (pRepEnt.IsValid())
			{
				pRepEnt->SetBoundToView(connectionId);

				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(191) },
					"View Bind Solar System Unstreamables Remaining Bind",
					"Binding remaining entity. Connection Id: $$, Entity id: $$",
					connectionId.GetIndex(),
					pRepEnt->GetEntityId());
			}
		}

		readInfo.m_bindingEntities.clear();
	}

	const CTimeValue endTime = gEnv->pTimer->GetAsyncTime();
	readInfo.m_totalWorkTime += endTime - startTime;

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
		"View Bind Solar System Unstreamables Finished",
		"Finished. Connection Id: $$, Total batches: $$, Num frames: $$, Took: $$ms",
		connectionId.GetIndex(),
		readInfo.m_entityBatches.size(),
		static_cast<unsigned int>(readInfo.m_numFrames),
		static_cast<float>(readInfo.m_totalWorkTime.GetSecondsAsDouble() * 1000.0));

	readInfo.m_bindingEntities.clear();
	readInfo.m_totalWorkTime = CTimeValue(0LL);
	readInfo.m_lastStreamingGroupRootIndex = 0;
	readInfo.m_numFrames = 1;
	readInfo.m_entityBatches.clear();

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationModel::ViewBindAllStreamableEntities(IReplicationView* pListener, bool excludeServerOnly)
{
	CIG_PROFILE_SCOPE("CReplicationModel::ViewBindAllStreamableEntities");
	CRY_ASSERT_MESSAGE(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber! [File: %s Line: %d Function: %s] ", __FILE__, __LINE__, __FUNCTION__);

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> solarSysRepEnts = FindSolarSystemRoots();
	if (solarSysRepEnts.empty())
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41004, "%s", "Failed to find Solar System Root"));
	}

	CRY_ASSERT_MESSAGE(solarSysRepEnts.size() == 1, "Ignoring everything but the initial solar system when streaming is disabled");

	CigPODWeakPtr<CReplicatedEntity> pSolarSysRepEnt = solarSysRepEnts[0];
	const SConnectionId connectionId = pListener->GetConnectionId();
	if (!pSolarSysRepEnt->TestBoundToView(connectionId))
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41009, "%s", "Solar system root not bound to listener"));
	}

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> streamingGroupRoots;
	streamingGroupRoots.reserve(1000);

	const unsigned int exclusionEntityFlags = ENTITY_FLAG_INDEPENDENTLY_STREAMABLE | ENTITY_FLAG_FORCE_STREAM_OUT | (excludeServerOnly ? ENTITY_FLAG_SERVER_ONLY : 0);

	CigFixedSizeFunction<16, 0, bool(CigPODWeakPtr<CReplicatedEntity>)> findStreamingGroupRoots = [exclusionEntityFlags, connectionId, &streamingGroupRoots](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
	{
		if (pRepEnt->IsUnstreamable())
		{
			return pRepEnt->TestBoundToView(connectionId);
		}

		if ((pRepEnt->GetFlags() & exclusionEntityFlags) == 0 && !pRepEnt->TestBoundToView(connectionId))
		{
			if (!pRepEnt->IsStreamingRoot())
			{
				return true;
			}

			streamingGroupRoots.emplace_back(pRepEnt);
		}

		return false;
	};

	findStreamingGroupRoots(pSolarSysRepEnt);
	pSolarSysRepEnt->ForEachChildRecursive(findStreamingGroupRoots);

	for (size_t i = 0; i < streamingGroupRoots.size(); ++i)
	{
		streamingGroupRoots[i]->ForEachChildRecursive(findStreamingGroupRoots);
	}

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> bindingEntities;
	for (CigPODWeakPtr<CReplicatedEntity> pStreamingGroupRootRepEnt : streamingGroupRoots)
	{
		CRY_ASSERT(!pStreamingGroupRootRepEnt->TestBoundToView(connectionId));
		bindingEntities.push_back(pStreamingGroupRootRepEnt);

		pStreamingGroupRootRepEnt->ForEachChildRecursive(
			[exclusionEntityFlags, connectionId, &bindingEntities](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
			{
				if (!pRepEnt->IsStreamingRoot() && (pRepEnt->GetFlags() & exclusionEntityFlags) == 0)
				{
					CRY_ASSERT(!pRepEnt->TestBoundToView(connectionId));
					CRY_ASSERT(!pRepEnt->IsUnstreamable());
					bindingEntities.push_back(pRepEnt);
					return true;
				}

				return false;
			});

		if (!pListener->Bind(eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(bindingEntities.data()), bindingEntities.size())))
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41010, "%s", "Failed to bind entities"));
		}

		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : bindingEntities)
		{
			pRepEnt->SetBoundToView(connectionId);
		}

		bindingEntities.clear();
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationModel::ViewBindAlwaysStreamedInEntities(IReplicationView* pListener, bool excludeServerOnly)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber!");

	if (CNetCVars::Get().net_force_stream_in_mission_entities == 0)
	{
		return IContextEstablishTask::eCER_Ok;
	}

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> solarSystemRoots = FindSolarSystemRoots();
	if (solarSystemRoots.empty())
	{
		return SDisconnectionInfo(41004, "%s", "Failed to find Solar System Root");
	}

	for (CigPODWeakPtr<CReplicatedEntity> pSolarSystemRoot : solarSystemRoots)
	{
		const SConnectionId connectionId = pListener->GetConnectionId();
		if (!pSolarSystemRoot->TestBoundToView(connectionId))
		{
			return SDisconnectionInfo(41009, "%s", "Solar system root not bound to listener");
		}

		std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> streamingGroupRoots;
		streamingGroupRoots.reserve(1000);

		const uint32 exclusionEntityFlags = 0x1000008u | (excludeServerOnly ? 0x20u : 0u);
		CigFixedSizeFunction<32, 0, bool(CigPODWeakPtr<CReplicatedEntity>)> collectStreamingGroupRoots =
			[exclusionEntityFlags, connectionId, &streamingGroupRoots](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
		{
			if (pRepEnt->IsUnstreamable())
			{
				return pRepEnt->TestBoundToView(connectionId);
			}

			if ((pRepEnt->GetFlags() & exclusionEntityFlags) == 0)
			{
				if (!pRepEnt->TestBoundToView(connectionId))
				{
					if (pRepEnt->IsStreamingGroupRoot() && pRepEnt->IsForceServerStreamedIn())
					{
						streamingGroupRoots.emplace_back(pRepEnt);
					}
				}
			}

			return false;
		};

		collectStreamingGroupRoots(pSolarSystemRoot);
		pSolarSystemRoot->ForEachChildRecursive(collectStreamingGroupRoots);

		std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> bindingEntities;
		for (CigPODWeakPtr<CReplicatedEntity> pStreamingGroupRootRepEnt : streamingGroupRoots)
		{
			CRY_ASSERT(!pStreamingGroupRootRepEnt->TestBoundToView(connectionId));
			bindingEntities.push_back(pStreamingGroupRootRepEnt);

			pStreamingGroupRootRepEnt->ForEachChildRecursive(
				[exclusionEntityFlags, connectionId, &bindingEntities](CigPODWeakPtr<CReplicatedEntity> pRepEnt) -> bool
			{
				if (!pRepEnt->IsStreamingGroupRoot() && (pRepEnt->GetFlags() & exclusionEntityFlags) == 0)
				{
					CRY_ASSERT(!pRepEnt->TestBoundToView(connectionId));
					CRY_ASSERT(!pRepEnt->IsUnstreamable());
					bindingEntities.push_back(pRepEnt);
					return true;
				}
				return false;
			});

			if (!pListener->Bind(bindingEntities))
			{
				return SDisconnectionInfo(41011, "%s", "Failed to bind entities");
			}

			for (CigPODWeakPtr<const CReplicatedEntity> pBoundRepEnt : bindingEntities)
			{
				pBoundRepEnt->SetBoundToView(connectionId);
			}
			bindingEntities.clear();
		}
	}

	return IContextEstablishTask::eCER_Ok;
}

bool CReplicationModel::GatherSolarSystemRoots(std::vector<EntityId>& outRoots) const
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber!");

	if (!m_pRootReplicatedEntity.IsValid())
	{
		return false;
	}

	m_pRootReplicatedEntity->ForEachChildRecursive(
		[&outRoots](CigPODWeakPtr<const CReplicatedEntity> pRepEnt) -> bool
	{
		if (pRepEnt->IsUnstreamable())
		{
			if (pRepEnt->GetClassId() == 1201409309u)
			{
				outRoots.push_back(pRepEnt->GetEntityId());
				return false;
			}
			return true;
		}
		return false;
	});

	return !outRoots.empty();
}

std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> CReplicationModel::NetDumpGetReplicatedEntities(const eastl::span<EntityId>& entityIds) const
{
	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> entities;

	if (!entityIds.empty())
	{
		entities.reserve(entityIds.size());
		for (const EntityId entityId : entityIds)
		{
			CigPODWeakPtr<const CReplicatedEntity> pRepEnt = GetReplicatedEntity(entityId);
			if (pRepEnt.IsValid())
			{
				if (std::find(entities.begin(), entities.end(), pRepEnt) == entities.end())
				{
					entities.push_back(pRepEnt);
				}
			}
		}
	}
	else if (m_pRootReplicatedEntity.IsValid())
	{
		entities.reserve(m_replicatedEntityPtrsByEntityId.Size());
		entities.push_back(m_pRootReplicatedEntity);
		m_pRootReplicatedEntity->ForEachChildRecursive(
			[&entities](CigPODWeakPtr<const CReplicatedEntity> pChild) -> bool
		{
			entities.push_back(pChild);
			return true;
		});
	}

	return entities;
}

void CReplicationModel::NetDumpReplicatedEntities(unsigned int flags, const eastl::span<EntityId>& entityIds) const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpObjectState] Start %s", entityIds.empty() ? "" : "(filtered)");
	CryLogAlways("==========================================================================");

	unsigned int noEntityCount = 0;
	unsigned int noAuthorityCount = 0;
	unsigned int localAuthorityCount = 0;
	unsigned int remoteAuthorityCount = 0;
	unsigned int numEntities = 0;

	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> entities = NetDumpGetReplicatedEntities(entityIds);

	for (CigPODWeakPtr<const CReplicatedEntity> pRepEnt : entities)
	{
		if (!pRepEnt.IsValid())
		{
			continue;
		}

		const IEntityPtr pEntity = pRepEnt->GetEntity();
		if (!pEntity.IsValid())
		{
			++noEntityCount;
			if ((flags & 1) == 0)
			{
				continue;
			}
		}

		++numEntities;

		CryStackStringT<char, 512> info = pRepEnt->FormatEntityInfoAsString();

		if ((flags & 2) != 0)
		{
			std::shared_ptr<IReplicationView> pAuthorityView = pRepEnt->GetAuthoritativeHost().lock();
			const char* szAuthorityState = "NoAuthority";
			if (pAuthorityView)
			{
				if (pAuthorityView->GetConnectionId() == SConnectionId::LocalGameConnectionId())
				{
					++localAuthorityCount;
					szAuthorityState = "LocalAuthority";
				}
				else
				{
					if (GetLocalHostType() == EHostType::Replicant)
					{
						szAuthorityState = pAuthorityView->GetDebugName();
					}
					else
					{
						szAuthorityState = "RemoteAuthority";
					}
					++remoteAuthorityCount;
				}
			}
			else
			{
				++noAuthorityCount;
			}

			CryStackStringT<char, 512> authorityStr;
			authorityStr.Format(", state=%15s", szAuthorityState);
			info += authorityStr;

			if (pRepEnt->HasForceStreamedInModifier() || pRepEnt->GetForceStreamedInRefCount() != 0)
			{
				CryStackStringT<char, 512> forceStreamStr;
				forceStreamStr.Format(", ForceStreamedInRefCount=%6u HasForceStreamedInModifier=%d", pRepEnt->GetForceStreamedInRefCount(), pRepEnt->HasForceStreamedInModifier() ? 1 : 0);
				info += forceStreamStr;
			}
		}

		if ((flags & 4) != 0)
		{
			CryStackStringT<char, 512> viewsStr;
			viewsStr.Format(", views=[%s]", GetConnectionsAsString(pRepEnt->GetBoundViews()).c_str());
			info += viewsStr;
		}

		CryLogAlways("%s", info.c_str());
	}

	CryLogAlways("==========================================================================");
	if ((flags & 8) != 0)
	{
		CryLogAlways("Num entity:       %10u", numEntities);
		if ((flags & 1) != 0)
		{
			CryLogAlways("No entity:        %10u", noEntityCount);
		}
		CryLogAlways("No Authority:     %10u", noAuthorityCount);
		CryLogAlways("Local Authority:  %10u", localAuthorityCount);
		CryLogAlways("Remote Authority: %10u", remoteAuthorityCount);
		CryLogAlways("Total bound:      %10zu", m_replicatedEntityPtrsByEntityId.Size());
		CryLogAlways("==========================================================================");
	}
	CryLogAlways("[NetDumpObjectState] End");
	CryLogAlways("==========================================================================");
}

void CReplicationModel::NetDumpSerializedVariableStats(const eastl::span<EntityId>& entityIds) const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpSerializedVariableStats] Start %s", entityIds.empty() ? "" : "(filtered)");
	CryLogAlways("==========================================================================");

	std::map<unsigned int, unsigned int, std::less<unsigned int>, TempAllocator<std::pair<const unsigned int, unsigned int>>> numEntitiesByNumVars;
	std::map<unsigned int, unsigned int, std::less<unsigned int>, TempAllocator<std::pair<const unsigned int, unsigned int>>> numVarsByBitSize;

	unsigned int numEntities = 0;
	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> entities = NetDumpGetReplicatedEntities(entityIds);

	for (CigPODWeakPtr<const CReplicatedEntity> pRepEnt : entities)
	{
		if (pRepEnt.IsValid())
		{
			++numEntities;
			const uint16 numVars = pRepEnt->GetNumSerializedVariables();
			++numEntitiesByNumVars[numVars];
			for (uint16 varIdx = 0; varIdx < numVars; ++varIdx)
			{
				const unsigned int numBits = pRepEnt->GetSerializedVariableByteSize(varIdx) * 8;
				++numVarsByBitSize[numBits];
			}
		}
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("Breakdown of entity counts grouped by number of variables");
	unsigned int runningTotalVars = 0;
	unsigned int runningTotalEntities = 0;
	for (const std::pair<const unsigned int, unsigned int>& entry : numEntitiesByNumVars)
	{
		const unsigned int numVars = entry.first;
		const unsigned int entityCount = entry.second;
		runningTotalEntities += entityCount;
		runningTotalVars += entityCount * numVars;
		CryLogAlways("  %4u vars in %5u entities (running total entities %6u)", numVars, entityCount, runningTotalEntities);
	}
	CryLogAlways("Found %u variables in %u objects", runningTotalVars, numEntities);
	CryLogAlways("==========================================================================");
	CryLogAlways("Breakdown of variable counts grouped by bit sizes");
	unsigned int totalVariables = 0;
	for (const std::pair<const unsigned int, unsigned int>& entry : numVarsByBitSize)
	{
		const unsigned int numBits = entry.first;
		const unsigned int varCount = entry.second;
		totalVariables += varCount;
		CryLogAlways("  %6u bits -> %7u variables (running total variables %6u)", numBits, varCount, totalVariables);
	}
	CryLogAlways("Found %u variables", totalVariables);
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpSerializedVariableStats] End");
	CryLogAlways("==========================================================================");
}

void CReplicationModel::NetDumpTerritories() const
{
	if (m_pTerritoryManagerLegacy)
	{
		m_pTerritoryManagerLegacy->NetDumpTerritories();
	}
	if (m_pTerritoryManager)
	{
		m_pTerritoryManager->NetDumpTerritories();
	}
}

void CReplicationModel::NetDumpCurrentTerritory(EntityId territoryId) const
{
	if (m_pTerritoryManagerLegacy)
	{
		m_pTerritoryManagerLegacy->NetDumpCurrentTerritory(territoryId);
	}
	if (m_pTerritoryManager)
	{
		m_pTerritoryManager->NetDumpCurrentTerritory(GetReplicatedEntity(territoryId));
	}
}

void CReplicationModel::NetDumpCurrentTerritoriesConfigurationToFile() const
{
	if (m_pTerritoryManagerLegacy)
	{
		m_pTerritoryManagerLegacy->NetDumpCurrentTerritoriesConfigurationToFile();
	}
	if (m_pTerritoryManager)
	{
		m_pTerritoryManager->NetDumpCurrentTerritoriesConfigurationToFile();
	}
}

void CReplicationModel::WriteStreamingGroupRootSummary(const char* sFormat, ...) const
{
	char* pBuffer = nullptr;
	unsigned int bufferOffset = 0;
	unsigned int bufferSize = 0;

	struct SAppendToSummary
	{
		char*& m_pBuffer;
		unsigned int& m_offset;
		const unsigned int& m_bufferSize;

		void operator()(const char* sSubFormat, ...) const
		{
			va_list args;
			va_start(args, sSubFormat);
			int written = vsnprintf(m_pBuffer + m_offset, m_bufferSize - m_offset, sSubFormat, args);
			va_end(args);
			if (written < 0)
			{
				written = -1;
			}
			if (written > 0)
			{
				unsigned int newOffset = static_cast<unsigned int>(written) + m_offset;
				if (m_bufferSize < newOffset)
				{
					newOffset = m_bufferSize;
				}
				m_offset = newOffset;
			}
			if (m_offset < m_bufferSize)
			{
				m_pBuffer[m_offset] = '\n';
				++m_offset;
			}
		}
	};

	SAppendToSummary appendToSummary{ pBuffer, bufferOffset, bufferSize };

	va_list args;
	va_start(args, sFormat);
	int written = vsnprintf(pBuffer + bufferOffset, bufferSize - bufferOffset, sFormat, args);
	va_end(args);
	if (written > 0)
	{
		unsigned int newOffset = static_cast<unsigned int>(written) + bufferOffset;
		if (bufferSize < newOffset)
		{
			newOffset = bufferSize;
		}
		bufferOffset = newOffset;
	}
	if (bufferOffset < bufferSize)
	{
		pBuffer[bufferOffset] = '\n';
		++bufferOffset;
	}

	if (m_pRootReplicatedEntity.IsValid())
	{
		m_pRootReplicatedEntity->ForEachChildRecursive(
			[&appendToSummary](CigPODWeakPtr<const CReplicatedEntity> pRepEnt) -> bool
		{
			if (pRepEnt->IsUnstreamable())
			{
				return true;
			}

			if (pRepEnt->IsStreamingGroupRoot())
			{
				CryStackStringT<char, 512> entityInfo = pRepEnt->FormatEntityInfoAsString();
				appendToSummary("%s", entityInfo.c_str());
			}

			return CNetCVars::Get().net_enable_streamable_streaming_root_parents != 0;
		});
	}
}

void CReplicationModel::OnClientReadyToRequestESSBindings(EntityId playerEntity)
{
	m_entitySubscriptionServiceClient->OnClientReadyToRequestESSBindings(playerEntity);
}

EMeshReadyState CReplicationModel::IsMeshReadyForPlayer(EntityId playerEntityId) const
{
	CigPODWeakPtr<const CReplicatedEntity> pPlayerRepEnt = ExternalGetReplicatedEntity(playerEntityId);
	if (!pPlayerRepEnt.IsValid())
	{
		return static_cast<EMeshReadyState>(0);
	}

	if (!m_pTerritoryManagerLegacy)
	{
		return static_cast<EMeshReadyState>(3);
	}

	if (!m_pTerritoryManagerLegacy->m_config->isolate_solar_systems)
	{
		return static_cast<EMeshReadyState>(3);
	}

	const EntityId solarSystemId = m_pTerritoryManagerLegacy->FindTerritorySolarSystem(pPlayerRepEnt->GetEntityId());
	for (const CTerritoryManagerLegacy::STerritoryGroup& territoryGroup : m_pTerritoryManagerLegacy->m_territoryGroups)
	{
		if (territoryGroup.m_solarSystemRoot == solarSystemId)
		{
			if (!territoryGroup.m_wasEverAssigned)
			{
				return static_cast<EMeshReadyState>(1);
			}
			return !territoryGroup.m_pServerView.expired() ? static_cast<EMeshReadyState>(3) : static_cast<EMeshReadyState>(2);
		}
	}

	return static_cast<EMeshReadyState>(1);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationModel::OnViewConnected(std::shared_ptr<IReplicationView> pSourceView)
{
	if (pSourceView == nullptr || pSourceView->GetRemoteHostType() != EHostType::GameServer)
	{
		return CigOptionalErrorResult<SDisconnectionInfo>();
	}

	if (m_pDGSManager != nullptr)
	{
		return m_pDGSManager->OnDGSConnected(pSourceView);
	}
	else if (m_pTerritoryManagerLegacy != nullptr)
	{
		m_pTerritoryManagerLegacy->OnSubscription(pSourceView);
	}
	else
	{
		if (CountGameServerViews() > 1)
		{
			return CigOptionalErrorResult<SDisconnectionInfo>(SDisconnectionInfo(30026, "%s", "Only 1 DGS connected is allowed without the dgs manager or legacy territory manager enabled"));
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>();
}

void CReplicationModel::OnViewFirstBind(std::shared_ptr<IReplicationView> pSourceView)
{
	if (pSourceView->GetRemoteHostType() != EHostType::GameServer)
	{
		return;
	}

	if (m_pDGSManager != nullptr)
	{
		m_pDGSManager->OnDGSUsed(pSourceView);
	}
}

void CReplicationModel::OnViewLastUnbind(std::shared_ptr<IReplicationView> pSourceView)
{
	if (pSourceView->GetRemoteHostType() == EHostType::GameServer)
	{
		if (m_pDGSManager != nullptr)
		{
			CigOptionalErrorResult<SDisconnectionInfo> result = m_pDGSManager->OnDGSUnused(pSourceView);
			if (!result)
			{
				pSourceView->Disconnect(result.GetError());
			}
		}
	}
}

void CReplicationModel::StartDummyServers(size_t count)
{
	for (size_t i = 0; i < count; ++i)
	{
		m_dummyServerViews.push_back(CReplicationViewNetworkedDummy::CreateReplicationViewNetworkedDummy());
	}
}

void CReplicationModel::NetDumpPlayers() const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpPlayers] Start");
	CryLogAlways("==========================================================================");

	for (const std::pair<const EntityId, unsigned int>& playerEntry : m_subscriptionsPlayerMap)
	{
		const SSubscription* pSubscription = GetSubscriptionByPlayerEntityId(playerEntry.first);
		std::weak_ptr<IReplicationView> pViewWeak;
		if (pSubscription != nullptr && pSubscription->pListener != nullptr)
		{
			pViewWeak = pSubscription->pListener;
		}

		if (std::shared_ptr<IReplicationView> pView = pViewWeak.lock())
		{
			CigPODWeakPtr<const CReplicatedEntity> pRepEnt = GetReplicatedEntity(playerEntry.first);
			std::shared_ptr<IReplicationView> pAuthHost = pRepEnt->GetAuthoritativeHost().lock();

			CryStringT<char> authorityInfo("unassigned");
			if (pAuthHost != nullptr)
			{
				authorityInfo.Format("%s", CryGUID::Destruct(pAuthHost->GetRemoteNetworkNodeId()).c_str());
			}

			CryLogAlways(
				"%s: <connId: %u>  <entityId: %llu> <authHost: %s>",
				CryGUID::Destruct(pView->GetRemoteNetworkNodeId()).c_str(),
				pView->GetConnectionId().GetIndex(),
				playerEntry.first.m_value,
				authorityInfo.c_str());
		}
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpPlayers] End");
	CryLogAlways("==========================================================================");
}

void CReplicationModel::NetDumpProcessViewCommands(const eastl::span<unsigned int>& connectionIndices, CigFixedSizeFunction<32, 0, void(std::shared_ptr<IReplicationView>)>&& command) const
{
	for (const SSubscription& subscription : m_subscriptionsArray)
	{
		if (std::shared_ptr<IReplicationView> pView = subscription.pListener)
		{
			const unsigned int connectionIndex = pView->GetConnectionId().GetIndex();
			if (connectionIndices.empty() || std::find(connectionIndices.begin(), connectionIndices.end(), connectionIndex) != connectionIndices.end())
			{
				command(pView);
			}
		}
	}
}

void CReplicationModel::NetDumpReplicatedEntitiesToFile() const
{
	if (gEnv->pEntityComponentSystem == nullptr || gEnv->pEntitySystem == nullptr)
	{
		CryLogAlways("NetDumpReplicatedEntitiesToFile failed because entity system is missing. This command won't work on services!");
		return;
	}

	CsvDebugFileWriter writer;
	writer.Open("%USER%/replicated_entities_dump.csv", ';');
	writer.Write("id");
	writer.Write("name");
	writer.Write("class");
	writer.Write("is_spawned");
	writer.Write("total_size");
	writer.Write("components");
	writer.NewLine();

	const std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> entities = NetDumpGetReplicatedEntities(eastl::span<EntityId>());
	for (const CigPODWeakPtr<const CReplicatedEntity>& pConstRepEnt : entities)
	{
		if (pConstRepEnt.IsValid())
		{
			CryStringT<char> idStr;
			idStr.Format("%llu", pConstRepEnt->GetId().m_value);
			writer.Write(static_cast<eastl::basic_string_view<char>>(idStr));

			writer.Write(pConstRepEnt->GetName());
			writer.Write(pConstRepEnt->GetEntityClassName());
			writer.Write(pConstRepEnt->IsSpawned() ? "True" : "False");

			CryStringT<char> totalSizeStr;
			totalSizeStr.Format("%llu", pConstRepEnt->GetAllocatedMemory());
			writer.Write(static_cast<eastl::basic_string_view<char>>(totalSizeStr));

			CryStringT<char> componentsStr;
			for (const SReplicatedComponentInfo& component : pConstRepEnt->GetComponents())
			{
				EComponentTypeIndex componentId = gEnv->pEntityComponentSystem->GetComponentIdFromStringHash(component.nameHash);
				componentsStr += gEnv->pEntityComponentSystem->GetComponentName(componentId);
				componentsStr += ' ';
			}
			if (!componentsStr.empty())
			{
				componentsStr.erase(componentsStr.length() - 1, CryStringT<char>::npos);
			}
			writer.Write(componentsStr.c_str());
			writer.NewLine();
		}
	}
}

void CReplicationModel::NetDumpEntityIdDistribution(size_t count) const
{
	CryLogAlways("size %zu", m_replicatedEntityPtrsByEntityId.Size());
	CryLogAlways("load_factor %f", m_replicatedEntityPtrsByEntityId.LoadFactor());
	CryLogAlways("bucket_size %zu", count);

	std::vector<EntityId, TempAllocator<EntityId>> ids;
	ids.reserve(m_replicatedEntityPtrsByEntityId.Size());
	ids.emplace_back(m_pRootReplicatedEntity->GetId());
	m_pRootReplicatedEntity->ForEachChildRecursive([&ids](CigPODWeakPtr<CReplicatedEntity> pChild)
	{
		ids.emplace_back(pChild->GetId());
	});
	std::sort(ids.begin(), ids.end(), std::less<>());

	std::map<size_t, size_t> runLengths;
	std::map<size_t, size_t> gapLengths;
	uint64_t prevId = 0;
	size_t runLength = 0;
	for (const EntityId id : ids)
	{
		if (prevId + 1 == id.m_value)
		{
			++runLength;
		}
		else
		{
			if (runLength > 1)
			{
				const size_t bucketEnd = ((runLength + count - 1) / count) * count;
				++runLengths[bucketEnd];
			}
			runLength = 1;
			if (id.m_value == 0xFFFFFFFFFFFFFFFCULL)
			{
				break;
			}
			const uint64_t gap = id.m_value - prevId - 1;
			const size_t bucketEnd = ((gap + count - 1) / count) * count;
			++gapLengths[bucketEnd];
		}
		prevId = id.m_value;
	}

	for (const std::pair<const size_t, size_t>& entry : runLengths)
	{
		CryLogAlways("run_length %zu to %zu, count=%zu", entry.first - count, entry.first - 1, entry.second);
	}
	for (const std::pair<const size_t, size_t>& entry : gapLengths)
	{
		CryLogAlways("gap_length %zu to %zu, count=%zu", entry.first - count, entry.first - 1, entry.second);
	}
}

void CReplicationModel::DebugForceEntityAuthority(EntityId entityId, unsigned int connectionIdx)
{
	if (connectionIdx >= 1024 || !m_subscriptionsBitSet.Test(connectionIdx))
	{
		CryLogAlways("Provided connection id is not valid");
		return;
	}

	if (std::shared_ptr<IReplicationView> pView = m_subscriptionsArray[connectionIdx].pListener)
	{
		CRY_ASSERT(pView->GetConnectionId().GetIndex() == connectionIdx);

		CigPODWeakPtr<const CReplicatedEntity> pRepEnt = GetReplicatedEntity(entityId);
		if (!pRepEnt.IsValid())
		{
			CryLogAlways("Requested replicated entity %llu not found", entityId.m_value);
			return;
		}

		if (!pRepEnt->TestBoundToView(pView->GetConnectionId()))
		{
			CryLogAlways("Requested replicated entity %llu not bound to requested view", entityId.m_value);
			return;
		}

		ChangeReplicatedEntityAuthority(pRepEnt, pView, EAuthorityChangeBehavior::ReplicationGroupUpdate);
	}
}

void CReplicationModel::NetworkTickPreUpdate()
{
	CIG_PROFILE_SCOPE("CReplicationModel::NetworkTickPreUpdate");

	CNetGlobalLock::SWriteLock globalWriteLock(CNetwork::s_pThis->m_globalLock, __FUNCSIG__, "");

	gProfileFunctions.pAppendTagString("Local HostType: %s", GetHostTypeAsString(GetLocalHostType()));
	for (uint8_t hostType = 0; hostType < 4; ++hostType)
	{
		gProfileFunctions.pAppendTagString("Num %s: %u", GetHostTypeAsString(static_cast<EHostType>(hostType)), m_remoteHostTypeCounter[hostType]);
	}

	ProcessForceStreamedInEntities();

	if (m_shouldFlushFunctorQueue)
	{
		m_shouldFlushFunctorQueue = false;
		m_needsCompleteEndNetworkFrame = true;
		m_functorQueue.Flush();
	}

	for (std::shared_ptr<CReplicationViewNetworkedDummy> pDummyView : m_dummyServerViews)
	{
		if (!pDummyView->m_functorQueue.Empty())
		{
			pDummyView->m_functorQueue.Flush();
		}
	}

	m_timer.Update();
	ProcessPotentialEvictions();
	ProcessPotentialViewBindChanges();
	ProcessQueuedViewBindChanges();
	UnbindUnsubscribedConnectionsFromHierarchy();

	if (m_needsCompleteEndNetworkFrame)
	{
		m_needsCompleteEndNetworkFrame = false;

		if (m_pStreamingBubbleManager != nullptr && m_pStarHashService != nullptr)
		{
			if (m_pTerritoryManager != nullptr && m_pTerritoryManager->m_config->enable_territory_usage_tracking.m_value != 0)
			{
				CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());
				for (CTerritoryManager::STerritory& territory : m_pTerritoryManager->m_territories)
				{
					territory.m_isInUse = false;
				}
			}

			m_pStreamingBubbleManager->UpdateBindCulling(m_subscriptionsForAllBatchesBitSet, m_pStarHashService);

			if (m_pTerritoryManager != nullptr)
			{
				m_pTerritoryManager->ResetUnusedGoverningViews();
			}
		}

		if (m_pSelectiveOCStreamingManager != nullptr)
		{
			m_pSelectiveOCStreamingManager->Update();
		}
	}

	PrepareStowBury();
	ProcessQueuedViewBindChanges();
	ProcessPotentialAuthorityChanges();

	if (m_pSpawnResolutionClient != nullptr)
	{
		m_pSpawnResolutionClient->NetworkTick();
	}

	if (gEnv->bDedicated)
	{
		m_entitySubscriptionServiceClient->Update();
	}

	if (m_pEntityGraphView != nullptr)
	{
		m_pEntityGraphView->ProcessAcks();
		m_pEntityGraphView->FlushCompletedRequests();
	}

	if (m_pDGSManager != nullptr)
	{
		m_pDGSManager->NetworkTick();
	}
}

void CReplicationModel::NetworkTickPostUpdate()
{
	CIG_PROFILE_SCOPE("CReplicationModel::NetworkTickPostUpdate");

	if (CNetCVars::Get().net_force_write_messages > 0 || CNetCVars::Get().net_test_msg_bandwidth_limit > 0)
	{
		ApplyToViews(m_subscriptionsBitSet, 2, [](std::shared_ptr<IReplicationView> pView)
		{
			CNetwork::s_pThis->m_scheduler.QueueJob(CNetScheduler::ESchedulerPhase::WriteMessages, [pViewWeak = std::weak_ptr<IReplicationView>(pView)]()
			{
				if (std::shared_ptr<IReplicationView> pLockedView = pViewWeak.lock())
				{
					pLockedView->WriteMessages();
				}
			});
		});
	}

	CNetGlobalLock::SWriteLock globalWriteLock(CNetwork::s_pThis->m_globalLock, __FUNCSIG__, "");

	ProcessToNetworkDirtyEntities();
	m_stowBuryQueue.Flush();
	CNetwork::s_pThis->m_scheduler.BlockingRunPhase(CNetScheduler::ESchedulerPhase::WriteMessages);
	ProcessDestroyEntities();
}

void CReplicationModel::AddEntityToDirtyList(EReplicatedEntityHandle handle)
{
	if (!m_fromGameDirtyEntitiesRWLock.TryRLock(__FUNCSIG__))
	{
		CRY_ASSERT_MESSAGE(false, "Some code is modifying entity states while the network safe zone is fetching them. This may corrupt serialization and/or memory. Look down the callstack to find the code that is misbehaving");
		m_fromGameDirtyEntitiesRWLock.RLock(__FUNCSIG__, "", true);
	}

	m_fromGameDirtyEntities.EmplaceBack(handle);
	m_fromGameDirtyEntitiesRWLock.RUnlock();
}

void CReplicationModel::TokenRequest(EReplicatedEntityHandle handle, const STokenRequestParams& requestParams)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = ReplicatedEntityHandleToWeakPtr(handle);
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		if (GetLocalHostType() == EHostType::Replicant)
		{
			const SSubscription* pSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
			if (pSubscription != nullptr)
			{
				const CigResult<SRequestTokenSuccess, ERequestTokenFailure> result = ProcessTokenRequest(pSubscription->pListener.get(), pRepEnt, requestParams);
				if (!result && result.GetError() == ERequestTokenFailure::UnauthorizedRequestedServerOnly)
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
						"Unauthorized Token Request in Legacy Server (Server-Only)",
						"Legacy server request for server-only token failed, requester is not considered a server entityId=$$ tokenId=$$",
						pRepEnt->GetEntityId().m_value,
						cigTraceFld_uint("tokenId", requestParams.m_tokenId));
				}
			}
			else
			{
				CRY_ASSERT_MESSAGE(false, "Token requests should not be issued from a replicant");
			}
		}
		else
		{
			ApplyToBoundViewsExcept(
				pRepEnt->GetBoundViews(),
				0x20u,
				SConnectionId::LocalGameConnectionId(),
				[pRepEnt, &requestParams](IReplicationView* pView)
				{
					pView->SendTokenRequest(pRepEnt, requestParams);
				});
		}
	}
}

CigResult<SRequestTokenSuccess, ERequestTokenFailure> CReplicationModel::RecvTokenRequest(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& requestParams)
{
	if (!pRepEnt || pRepEnt->IsRemoving())
	{
		return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeError(ERequestTokenFailure::NoEvent);
	}

	return ProcessTokenRequest(pSourceView, CigPODWeakPtr<CReplicatedEntity>::ConstCast(pRepEnt), requestParams);
}

CigResult<SRequestTokenSuccess, ERequestTokenFailure> CReplicationModel::ProcessTokenRequest(IReplicationView* pSourceView, CigPODWeakPtr<CReplicatedEntity> pRepEnt, const STokenRequestParams& requestParams)
{
	const bool requesterIsServer = pSourceView->GetRemoteHostType() != EHostType::GameClient;
	const CigResult<SRequestTokenSuccess, ERequestTokenFailure> result = pRepEnt->RequestToken(requestParams, pSourceView->GetRemoteNetworkNodeId(), requesterIsServer);
	if (result)
	{
		if (result.GetSuccess().m_authorityLostOwnership)
		{
			pRepEnt->GetLayout().GetToken(requestParams.m_tokenId);
			if (std::shared_ptr<IReplicationView> pAuthoritativeHost = pRepEnt->GetAuthoritativeHost().lock())
			{
				STokenEventParams eventParams;
				eventParams.m_tokenId = requestParams.m_tokenId;
				eventParams.m_requestId = 0;
				eventParams.m_eventType = static_cast<ESerializedTokenEventType>(3);
				pAuthoritativeHost->SendTokenEvent(pRepEnt, eventParams);
			}
		}

		if (result.GetSuccess().m_shouldSendEvent)
		{
			STokenEventParams eventParams;
			eventParams.m_tokenId = requestParams.m_tokenId;
			eventParams.m_requestId = requestParams.m_requestId;
			eventParams.m_eventType = static_cast<ESerializedTokenEventType>(1);
			pSourceView->SendTokenEvent(pRepEnt, eventParams);
		}
	}
	else
	{
		if (result.GetError() != ERequestTokenFailure::NoEvent)
		{
			STokenEventParams eventParams;
			eventParams.m_tokenId = requestParams.m_tokenId;
			eventParams.m_requestId = requestParams.m_requestId;
			eventParams.m_eventType = static_cast<ESerializedTokenEventType>(0);
			pSourceView->SendTokenEvent(pRepEnt, eventParams);
		}
	}

	return result;
}

void CReplicationModel::TokenRelease(EReplicatedEntityHandle handle, uint16_t tokenId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = ReplicatedEntityHandleToWeakPtr(handle);
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		if (GetLocalHostType() == EHostType::Replicant)
		{
			const SSubscription* pSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
			if (pSubscription != nullptr)
			{
				if (pRepEnt->TestBoundToView(pSubscription->pListener->GetConnectionId()))
				{
					ProcessTokenRelease(pSubscription->pListener->GetRemoteNetworkNodeId(), pRepEnt, tokenId);
				}
			}
			else
			{
				CRY_ASSERT_MESSAGE(false, "Token releases should not be issued from a replicant");
			}
		}
		else
		{
			ApplyToBoundViewsExcept(
				pRepEnt->GetBoundViews(),
				0x20u,
				SConnectionId::LocalGameConnectionId(),
				[pRepEnt, tokenId](IReplicationView* pView)
				{
					pView->SendTokenRelease(pRepEnt, tokenId);
				});
		}
	}
}

void CReplicationModel::RecvTokenRelease(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t tokenId)
{
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		ProcessTokenRelease(pSourceView->GetRemoteNetworkNodeId(), CigPODWeakPtr<CReplicatedEntity>::ConstCast(pRepEnt), tokenId);
	}
}

void CReplicationModel::ProcessTokenRelease(SNetworkNodeId releasingNodeId, CigPODWeakPtr<CReplicatedEntity> pRepEnt, uint16_t tokenId)
{
	const SSubscription* pNewOwnerSubscription = nullptr;
	CigResult<CReplicatedEntity::SReleaseTokenSuccess, CReplicatedEntity::SReleaseTokenFailure> result;

	while (true)
	{
		result = pRepEnt->ReleaseToken(tokenId, releasingNodeId);
		if (!result)
		{
			break;
		}

		pNewOwnerSubscription = GetSubscriptionByNetworkNodeId(result.GetSuccess().m_newOwnerNodeId);
		if (pNewOwnerSubscription != nullptr && pNewOwnerSubscription->pListener != nullptr && pRepEnt->TestBoundToView(pNewOwnerSubscription->pListener->GetConnectionId()))
		{
			break;
		}

		pNewOwnerSubscription = nullptr;
		releasingNodeId = result.GetSuccess().m_newOwnerNodeId;
	}

	if (pNewOwnerSubscription != nullptr)
	{
		STokenEventParams eventParams;
		eventParams.m_tokenId = tokenId;
		eventParams.m_requestId = result.GetSuccess().m_requestId;
		eventParams.m_eventType = static_cast<ESerializedTokenEventType>(1);
		pNewOwnerSubscription->pListener->SendTokenEvent(pRepEnt, eventParams);
	}
	else if (result.GetError().m_shouldNotifyAuthority)
	{
		if (std::shared_ptr<IReplicationView> pAuthoritativeHost = pRepEnt->GetAuthoritativeHost().lock())
		{
			STokenEventParams eventParams;
			eventParams.m_tokenId = tokenId;
			eventParams.m_requestId = 0;
			eventParams.m_eventType = static_cast<ESerializedTokenEventType>(2);
			pAuthoritativeHost->SendTokenEvent(pRepEnt, eventParams);
		}
	}
}

void CReplicationModel::RecvTokenEvent(const IReplicationView*, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, const STokenEventParams& eventParams)
{
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pConstRepEnt;
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		if (m_pGameContextProxy != nullptr)
		{
			m_pGameContextProxy->OnTokenEvent(SConnectionId::LocalGameConnectionId().GetIndex(), pRepEnt->GetEntityId(), pRepEnt->GetNetworkComponent(), eventParams);
		}
	}
}

void CReplicationModel::OnTokensAbandoned(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	CRY_ASSERT_MESSAGE(GetLocalHostType() == EHostType::Replicant, "Tokens being abandoned on a replication client");

	if (m_isProcessingUnbinds)
	{
		m_abandonedTokensQueue.emplace_back(pSourceView->GetRemoteNetworkNodeId(), pRepEnt);
	}
	else
	{
		ReleaseAbandonedTokens(pSourceView->GetRemoteNetworkNodeId(), pRepEnt);
	}
}

void CReplicationModel::ReleaseAbandonedTokens(SNetworkNodeId releasingNodeId, CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		for (uint16_t i = 0; i < pRepEnt->GetLayout().GetNumTokens(); ++i)
		{
			if (pRepEnt->GetLayout().GetToken(i).m_preferredOwner != static_cast<EPreferredTokenOwner>(2))
			{
				ProcessTokenRelease(releasingNodeId, CigPODWeakPtr<CReplicatedEntity>::ConstCast(pRepEnt), i);
			}
		}
	}
}

void CReplicationModel::SendRemoteMethodCall(EReplicatedEntityHandle handle, SRemoteMethodCall&& remoteCall)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = ReplicatedEntityHandleToWeakPtr(handle);
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		if (pRepEnt->ValidateRemoteMethodCall(remoteCall))
		{
			if (GetLocalHostType() == EHostType::Replicant)
			{
				const SSubscription* pSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
				RouteRemoteMethodCall(pSubscription->pListener.get(), pSubscription->pListener->GetRemoteNetworkNodeId(), INVALID_NETWORK_NODE_ID, pRepEnt, std::move(remoteCall));
			}
			else
			{
				ApplyToBoundViewsExcept(
					pRepEnt->GetBoundViews(),
					0x20u,
					SConnectionId::LocalGameConnectionId(),
					[pRepEnt, &remoteCall](IReplicationView* pView)
					{
						pView->SendRemoteMethodCall(pRepEnt, remoteCall);
					});
			}
		}
	}
}

void CReplicationModel::RecvRemoteMethodCall(IReplicationView* pSourceView, SNetworkNodeId fromNodeId, SNetworkNodeId toNodeId, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, SRemoteMethodCall&& remoteCall)
{
	if (pSourceView != nullptr)
	{
		if (pRepEnt && !pRepEnt->IsRemoving())
		{
			if (pRepEnt->ValidateRemoteMethodCall(remoteCall))
			{
				if (GetLocalHostType() == EHostType::Replicant)
				{
					RouteRemoteMethodCall(pSourceView, fromNodeId, toNodeId, pRepEnt, std::move(remoteCall));
				}
				else
				{
					if (m_pGameContextProxy != nullptr)
					{
						m_pGameContextProxy->RecvRemoteMethodCall(pSourceView->GetConnectionId().GetIndex(), pRepEnt->GetNetworkComponent(), fromNodeId, std::move(remoteCall));
					}
				}
			}
		}
		else
		{
			CRY_ASSERT_MESSAGE(GetLocalHostType() == EHostType::Replicant, "Rejected remote method recv on MISSING entity entityId=%llu", pRepEnt->GetEntityId().m_value);
		}
	}
}

void CReplicationModel::SendRemoteMethodCallResponse(EReplicatedEntityHandle handle, SNetworkNodeId toNodeId, SRemoteMethodCall&& remoteCall)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (toNodeId == INVALID_NETWORK_NODE_ID)
	{
		CRY_ASSERT_MESSAGE(false, "Invalid destination specified in response message");
		return;
	}

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = ReplicatedEntityHandleToWeakPtr(handle);
	if (pRepEnt && !pRepEnt->IsRemoving())
	{
		if (pRepEnt->ValidateRemoteMethodCall(remoteCall))
		{
			if (GetLocalHostType() == EHostType::Replicant)
			{
				const SSubscription* pSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
				RouteRemoteMethodCall(pSubscription->pListener.get(), pSubscription->pListener->GetRemoteNetworkNodeId(), toNodeId, pRepEnt, std::move(remoteCall));
			}
			else
			{
				ApplyToBoundViewsExcept(
					pRepEnt->GetBoundViews(),
					0x20u,
					SConnectionId::LocalGameConnectionId(),
					[pRepEnt, &remoteCall, toNodeId](IReplicationView* pView)
					{
						pView->SendRemoteMethodCallResponse(pRepEnt, remoteCall, toNodeId);
					});
			}
		}
	}
}

void CReplicationModel::RouteRemoteMethodCall(IReplicationView* pSourceView, SNetworkNodeId fromNodeId, SNetworkNodeId toNodeId, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, SRemoteMethodCall&& remoteCall)
{
	const CSerializedEntityLayout::SRemoteMethod& remoteMethod = pRepEnt->GetLayout().GetRemoteMethod(remoteCall.m_methodId);
	std::shared_ptr<IReplicationView> pAuthorityView = pRepEnt->GetAuthoritativeHost();
	if (!pAuthorityView)
	{
		cigTrace(
			ESeverity::Notice,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"No Authoritative Host For Remote Method Routing",
			"Ignoring received remote method call because there is no authoritative host fromNodeId=[$$] entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(fromNodeId.m_val),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			pRepEnt->GetLookupId().GetIndex(),
			pRepEnt->GetLookupId().GetSalt(),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClassName()),
			pRepEnt->GetEntityClassCRC());
		return;
	}

	const bool senderIsAuthority = (pAuthorityView.get() == pSourceView);
	const bool tokenExists = (remoteMethod.m_tokenId != CSerializedEntityLayout::INVALID_TOKEN_ID);
	const bool senderIsTokenOwner = tokenExists && pRepEnt->IsTokenOwner(remoteMethod.m_tokenId, fromNodeId, senderIsAuthority);

	bool isAuthorized = false;
	switch (remoteMethod.m_direction)
	{
	case ESerializedRemoteMethodDirection::Multicast:
		isAuthorized = senderIsAuthority;
		break;
	case ESerializedRemoteMethodDirection::Token:
		isAuthorized = tokenExists && senderIsAuthority;
		break;
	case ESerializedRemoteMethodDirection::Authority:
		isAuthorized = !senderIsAuthority && (!tokenExists || senderIsTokenOwner);
		break;
	default:
		CRY_ASSERT(false, "Invalid ESerializedRemoteMethodDirection");
		break;
	}

	if (!isAuthorized)
	{
		cigTrace(
			ESeverity::Notice,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"Invalid Remote Method Send",
			"Ignoring remote method sent by an unauthorized node methodId=[$$] direction=[$$] senderNodeId=[$$] senderIsAuthority=[$$] tokenExists=[$$] senderIsTokenOwner=[$$] entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			remoteCall.m_methodId,
			static_cast<int>(remoteMethod.m_direction),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(fromNodeId.m_val),
			senderIsAuthority,
			tokenExists,
			senderIsTokenOwner,
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			pRepEnt->GetLookupId().GetIndex(),
			pRepEnt->GetLookupId().GetSalt(),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClassName()),
			pRepEnt->GetEntityClassCRC());
		return;
	}

	if (toNodeId != INVALID_NETWORK_NODE_ID)
	{
		const SSubscription* pTargetSubscription = GetSubscriptionByNetworkNodeId(toNodeId);
		if (pTargetSubscription != nullptr && pTargetSubscription->pListener != nullptr)
		{
			if (pRepEnt->TestBoundToView(pTargetSubscription->pListener->GetConnectionId()))
			{
				pTargetSubscription->pListener->SendRemoteMethodCall(pRepEnt, remoteCall, pSourceView->GetRemoteNetworkNodeId());
			}
		}
	}
	else if (remoteMethod.m_direction == ESerializedRemoteMethodDirection::Multicast)
	{
		if (pRepEnt.IsValid())
		{
			ApplyToBoundViewsExcept(
				pRepEnt->GetBoundViews(),
				EReplicationViewEvent::eRVE_RemoteMethodsAndTokens,
				pSourceView->GetConnectionId(),
				[pRepEnt, &remoteCall, pSourceView](IReplicationView* pView)
				{
					pView->SendRemoteMethodCall(pRepEnt, remoteCall, pSourceView->GetRemoteNetworkNodeId());
				});
		}
	}
	else if (remoteMethod.m_direction == ESerializedRemoteMethodDirection::Token)
	{
		std::vector<SNetworkNodeId, TempAllocator<SNetworkNodeId>> tokenOwners;
		pRepEnt->GetTokenOwners(remoteMethod.m_tokenId, tokenOwners);
		for (const SNetworkNodeId& tokenOwnerNodeId : tokenOwners)
		{
			const SSubscription* pTargetSubscription = GetSubscriptionByNetworkNodeId(tokenOwnerNodeId);
			if (pTargetSubscription != nullptr)
			{
				IReplicationView* pTargetView = pTargetSubscription->pListener.get();
				if (pTargetView != nullptr && pTargetView != pSourceView)
				{
					if (pRepEnt->TestBoundToView(pTargetView->GetConnectionId()))
					{
						pTargetView->SendRemoteMethodCall(pRepEnt, remoteCall, pSourceView->GetRemoteNetworkNodeId());
					}
				}
			}
		}
	}
	else if (remoteMethod.m_direction == ESerializedRemoteMethodDirection::Authority)
	{
		if (m_pGameContextProxy != nullptr)
		{
			CRY_ASSERT(pSourceView->GetConnectionId() != SConnectionId::LocalGameConnectionId());
			m_pGameContextProxy->RecvRemoteMethodCall(
				pSourceView->GetConnectionId().GetIndex(),
				pRepEnt->GetNetworkComponent(),
				pSourceView->GetRemoteNetworkNodeId(),
				std::move(remoteCall));
		}
		else
		{
			pAuthorityView->SendRemoteMethodCall(pRepEnt, remoteCall, pSourceView->GetRemoteNetworkNodeId());
		}
	}
	else
	{
		CRY_ASSERT(false, "Remote Method direction appears to have been corrupted by another thread");
	}
}

void CReplicationModel::RecvEntitySnapshotUpdate(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, CSerializedStreamReader& reader, const bool isFlush)
{
	CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
	const uint16_t dirtyFlags = ReadEntitySnapshotUpdate(pSourceView, pRepEnt, reader);
	if (m_pGameContextProxy != nullptr && dirtyFlags != 0)
	{
		if (isFlush)
		{
			pRepEnt->SetModifier(EReplicatedEntityModifiers::FlushToGame);
		}
		pRepEnt->AddToGameDirtyFlags(dirtyFlags);
		if (!pRepEnt->HasModifier(EReplicatedEntityModifiers::ToGameDirty))
		{
			pRepEnt->SetModifier(EReplicatedEntityModifiers::ToGameDirty);
			m_toGameDirtyEntities.PushBack(pRepEnt);
		}
	}
}

ERecvLayoutChangeResult CReplicationModel::RecvEntityLayoutChange(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, const SNetEntitySignature& signature, CSerializedEntityLayout&& layout)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);

	const EHostType sourceHostType = pSourceView->GetRemoteHostType();
	CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
	const bool hadClientFinalLayout = pRepEnt->HasModifier(EReplicatedEntityModifiers::LayoutClientFinal);
	const uint32_t oldClientLayoutHash = pRepEnt->GetSignature().m_clientLayoutHash;

	const ERecvLayoutChangeResult result = pRepEnt->RecvLayoutChange(pSourceView->GetConnectionId(), sourceHostType, signature, std::move(layout));
	if (result == ERecvLayoutChangeResult::OkUpdated)
	{
		const uint32_t newClientLayoutHash = pRepEnt->GetSignature().m_clientLayoutHash;
		const bool clientLayoutChanged = (oldClientLayoutHash != newClientLayoutHash);
		const bool disconnectClients = hadClientFinalLayout && clientLayoutChanged;
		CRY_ASSERT(!disconnectClients || pRepEnt->IsIndependentlyStreamable());

		if (pRepEnt.IsValid())
		{
			ApplyToBoundViewsExcept(
				pRepEnt->GetBoundViews(),
				EReplicationViewEvent::eRVE_ViewSync,
				pSourceView->GetConnectionId(),
				[pConstRepEnt, clientLayoutChanged, disconnectClients](IReplicationView* pView)
				{
					if (pView->GetRemoteHostType() == EHostType::GameClient)
					{
						if (disconnectClients)
						{
							pView->SendEntityLayoutCompareAndDisconnect(pConstRepEnt);
						}
						else if (clientLayoutChanged)
						{
							pView->SendEntityLayoutFinal(pConstRepEnt);
						}
					}
					else
					{
						pView->SendEntityLayoutFinal(pConstRepEnt);
					}
				});
		}
	}

	return result;
}

void CReplicationModel::RecvEntityLayoutConfirmed(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, unsigned int layoutHash)
{
	const EHostType sourceHostType = pSourceView->GetRemoteHostType();
	CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
	CRY_ASSERT(layoutHash == pRepEnt->GetSignature().ExtractLayoutHashForHostType(sourceHostType));

	cigTrace(
		ESeverity::Debug,
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
		"Recv Layout Confirmed",
		"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, numToks=$$, numRMs=$$, numVars=$$, layoutHash=$$, remoteHostType=$$",
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
		pRepEnt->GetLookupId().GetIndex(),
		pRepEnt->GetLookupId().GetSalt(),
		cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClassName()),
		pRepEnt->GetEntityClassCRC(),
		pRepEnt->GetLayout().GetNumTokens(),
		pRepEnt->GetLayout().GetNumRemoteMethods(),
		pRepEnt->GetLayout().GetNumVariables(),
		layoutHash,
		GetHostTypeAsString(sourceHostType));

	if (sourceHostType == EHostType::GameClient)
	{
		pRepEnt->SetModifier(EReplicatedEntityModifiers::LayoutClientFinal);
	}
	else
	{
		pRepEnt->SetModifier(EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal);
	}
}

bool CReplicationModel::RecvEntityLayoutFinal(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, unsigned int newLayoutHash)
{
	const EHostType sourceHostType = pSourceView->GetRemoteHostType();
	CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
	const uint32_t localLayoutHash = pRepEnt->GetSignature().ExtractLayoutHashForHostType(sourceHostType);

	cigTrace(
		ESeverity::Debug,
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
		"Recv Final Layout",
		"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, numToks=$$, numRMs=$$, numVars=$$, localLayout=$$, remoteLayout=$$, remoteHostType=$$",
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
		pRepEnt->GetLookupId().GetIndex(),
		pRepEnt->GetLookupId().GetSalt(),
		cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClassName()),
		pRepEnt->GetEntityClassCRC(),
		pRepEnt->GetLayout().GetNumTokens(),
		pRepEnt->GetLayout().GetNumRemoteMethods(),
		pRepEnt->GetLayout().GetNumVariables(),
		localLayoutHash,
		newLayoutHash,
		GetHostTypeAsString(sourceHostType));

	if (GetLocalHostType() != EHostType::Replicant)
	{
		const bool hasFinalLayout = (sourceHostType == EHostType::GameClient)
			? pRepEnt->HasModifier(EReplicatedEntityModifiers::LayoutClientFinal)
			: pRepEnt->HasModifier(EReplicatedEntityModifiers::LayoutServerFinal);
		if (!hasFinalLayout)
		{
			SNetEntitySignature newSignature;
			newSignature.m_clientLayoutHash = newLayoutHash;
			newSignature.m_serverLayoutHash = newLayoutHash;
			pRepEnt->SetSignature(newSignature);
			pRepEnt->SetModifier(
				sourceHostType == EHostType::GameClient
				? EReplicatedEntityModifiers::LayoutClientFinal
				: (EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal));
			return true;
		}
	}

	if (localLayoutHash == newLayoutHash)
	{
		pRepEnt->SetModifier(
			sourceHostType == EHostType::GameClient
			? EReplicatedEntityModifiers::LayoutClientFinal
			: (EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal));
		return true;
	}

	cigTrace(
		ESeverity::Error,
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
		"Final Layout Mismatch",
		"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, numToks=$$, numRMs=$$, numVars=$$, localLayout=$$, remoteLayout=$$",
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
		pRepEnt->GetLookupId().GetIndex(),
		pRepEnt->GetLookupId().GetSalt(),
		cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClassName()),
		pRepEnt->GetEntityClassCRC(),
		pRepEnt->GetLayout().GetNumTokens(),
		pRepEnt->GetLayout().GetNumRemoteMethods(),
		pRepEnt->GetLayout().GetNumVariables(),
		localLayoutHash,
		newLayoutHash);
	return false;
}

void CReplicationModel::OnNotifyCrossShardStow(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	DestroyReplicatedEntityHierarchyNoEviction(const_pointer_cast<CReplicatedEntity>(pRepEnt));
}

void CReplicationModel::RecvForeignStow(const eastl::span<EntityId>& entityIds)
{
	if (entityIds.empty())
	{
		return;
	}

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> entitiesToDestroy;
	entitiesToDestroy.reserve(entityIds.size());

	std::unordered_set<EntityId, std::hash<EntityId>, std::equal_to<EntityId>, TempAllocator<EntityId>> requestedEntityIds;
	requestedEntityIds.reserve(entityIds.size());

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> nonRootEntities;
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> entitiesToEvict;
	CCigBitSet<1024> unbindBitSet;
	cigFld::ContentList stowedEntitiesList(10);

	for (const EntityId& entityId : entityIds)
	{
		CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = GetReplicatedEntity(entityId);
		if (pConstRepEnt.IsValid())
		{
			requestedEntityIds.emplace(entityId);
			CigPODWeakPtr<CReplicatedEntity> pRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(pConstRepEnt);
			if ((pRepEnt->GetFlags() & 0x1800) == 0x1000)
			{
				pRepEnt->ForEachChildRecursive([this, pRepEnt, &entitiesToDestroy, &entitiesToEvict, &unbindBitSet](CigPODWeakPtr<CReplicatedEntity> pChild) -> bool
				{
					if ((pChild->GetModifiers() & 2) == 0)
					{
						if ((pChild->GetFlags() & 0x1800) == 0x1000)
						{
							entitiesToEvict.push_back(pChild);
							return false;
						}

						pChild->AddModifiers(2);
						entitiesToDestroy.push_back(pChild);
						unbindBitSet |= pRepEnt->GetBoundViews();
					}
					return true;
				});

				pRepEnt->AddModifiers(2);
				entitiesToDestroy.push_back(pRepEnt);
				unbindBitSet |= pRepEnt->GetBoundViews();
				stowedEntitiesList.Add("$$", entityId);
			}
			else
			{
				nonRootEntities.push_back(pRepEnt);
			}
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(166) },
				"Foreign Stow (Unknown Entity)",
				"An entity that is not in the replication layer was part of a foreign stow's list, this probably means the entity has been buried since which will fail and we'll realise this entity is gone once we requery for it. EntityId[$$]",
				STraceScope::GetTraceId(),
				entityId);
		}
	}

	for (CigPODWeakPtr<CReplicatedEntity> pNonRootRepEnt : nonRootEntities)
	{
		if ((pNonRootRepEnt->GetModifiers() & 2) == 0)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(166) },
				"Foreign Stow (Unexpected Entity)",
				"Entity that was originally requested to be removed is not a replication root and is not part of a replication group that is being removed. This entity will not be removed to avoid breaking its replcation group. entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				STraceScope::GetTraceId(),
				pNonRootRepEnt->GetEntityId(),
				pNonRootRepEnt->GetLookupId().GetIndex(),
				pNonRootRepEnt->GetLookupId().GetSalt(),
				pNonRootRepEnt->GetClass()->GetName(),
				pNonRootRepEnt->GetEntityClassCRC());
		}
	}

	for (CigPODWeakPtr<CReplicatedEntity> pRepEntToDestroy : entitiesToDestroy)
	{
		if ((pRepEntToDestroy->GetFlags() & 0x1800) != 0x1000)
		{
			if (requestedEntityIds.find(pRepEntToDestroy->GetEntityId()) == requestedEntityIds.end())
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(166) },
					"Foreign Stow (Extra Entity)",
					"An extra entity has been included in the remove list that was not part of the original entity id list. This should not happen but the entity must be removed to avoid leaving behind orphaned entities. entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
					STraceScope::GetTraceId(),
					pRepEntToDestroy->GetEntityId(),
					pRepEntToDestroy->GetLookupId().GetIndex(),
					pRepEntToDestroy->GetLookupId().GetSalt(),
					pRepEntToDestroy->GetClass()->GetName(),
					pRepEntToDestroy->GetEntityClassCRC());
			}
		}
	}

	for (CigPODWeakPtr<CReplicatedEntity> pEntityToEvict : entitiesToEvict)
	{
		if ((pEntityToEvict->GetModifiers() & 2) == 0)
		{
			CigPODWeakPtr<CReplicatedEntity> pEvictionRoot = FindEvictionRoot(pEntityToEvict);
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(166) },
				"Foreign Stow (Evict)",
				"Evicting entity as part of a foreign stow. EntityToEvict{entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$} EvictionRoot{entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$}",
				STraceScope::GetTraceId(),
				pEntityToEvict->GetEntityId(),
				pEntityToEvict->GetLookupId().GetIndex(),
				pEntityToEvict->GetLookupId().GetSalt(),
				pEntityToEvict->GetClass()->GetName(),
				pEntityToEvict->GetEntityClassCRC(),
				pEvictionRoot->GetEntityId(),
				pEvictionRoot->GetLookupId().GetIndex(),
				pEvictionRoot->GetLookupId().GetSalt(),
				pEvictionRoot->GetClass()->GetName(),
				pEvictionRoot->GetEntityClassCRC());
			EvictToZoneHost(pEntityToEvict, pEvictionRoot);
		}
	}

	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>> entitiesToUnbind(
		reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(entitiesToDestroy.data()),
		entitiesToDestroy.size());
	ApplyToViews(unbindBitSet, 0xC, [&entitiesToUnbind](std::shared_ptr<IReplicationView> pView)
	{
		pView->OnExternalEntityRemoval(entitiesToUnbind);
	});

	const CCigBitSet<1024> invertedUnbindBitSet = ~unbindBitSet;
	for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entitiesToDestroy)
	{
		pRepEnt->GetBoundViews() &= invertedUnbindBitSet;
		if (CCigBitSet<1024>* pFullyBoundServerViews = pRepEnt->GetFullyBoundServerViews())
		{
			*pFullyBoundServerViews &= invertedUnbindBitSet;
		}
	}

	DestroyReplicatedEntities(entitiesToDestroy);

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(166), static_cast<ETraceTag>(165) },
		"Foreign Stow (Complete)",
		"A foreign stow has been processed successfully. FirstEntity[$$]",
		STraceScope::GetTraceId(),
		entityIds[0],
		stowedEntitiesList);
}

void CReplicationModel::RecvEntityOwnershipUpdate(IReplicationView* pSourceView, EntityId entityId, const SReplicatedOwnership& ownership)
{
	CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = GetReplicatedEntity(entityId);
	if (pConstRepEnt.IsValid())
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(pConstRepEnt);
		const SConnectionId& connectionId = pSourceView->GetConnectionId();
		uint16_t dirtyFlags = 0;

		if (pRepEnt->GetOwnerId() != ownership.m_ownerId)
		{
			pRepEnt->SetOwnerId(ownership.m_ownerId);
			dirtyFlags = 0x100;
		}
		if (pRepEnt->GetOwnershipLastStatusChangeTime() != ownership.m_lastStatusChangeTime)
		{
			dirtyFlags |= 0x200u;
			pRepEnt->SetOwnershipLastStatusChangeTime(ownership.m_lastStatusChangeTime);
		}
		if (pRepEnt->GetOwnershipStatus() != ownership.m_status)
		{
			pRepEnt->SetOwnershipStatus(ownership.m_status);
			dirtyFlags |= 0x400u;
		}

		if (dirtyFlags != 0)
		{
			pRepEnt->UpdateDirtyPropertySequenceNumbers(connectionId, dirtyFlags, true);
			QueueToNetworkDirtyEntity(pRepEnt, dirtyFlags);
		}
	}
}

void CReplicationModel::SendGameNetMsg(const CSerializedBuffer& buffer, SNetworkNodeId toNodeId, EGameNetMsgSendMode sendMode)
{
	CIG_PROFILE_SCOPE("CReplicationModel::SendGameNetMsg");

	CRY_ASSERT((gEnv->IsClient() && gEnv->bServer) == false);

	CBitStream bitStream(buffer.Data(), buffer.Size() * 8, false);

	switch (sendMode)
	{
	case EGameNetMsgSendMode::eGNMSM_CLIENT_TO_SERVER:
	{
		ApplyToViews(m_subscriptionsBitSet, 0x800, [&bitStream](std::shared_ptr<IReplicationView> pView)
		{
			pView->SendGameNetMsgToServer(gEnv->pNetwork->GetLocalNetworkNodeId(), gEnv->pNetwork->GetLocalClientPlayerId(), bitStream);
			bitStream.SetBitPos(0);
		});
		break;
	}
	case EGameNetMsgSendMode::eGNMSM_SERVER_TO_CLIENT:
	{
		if (GetLocalHostType() == EHostType::GameServer)
		{
			ApplyToAllViewsExcept(m_subscriptionsBitSet, 0x800, SConnectionId::LocalGameConnectionId(), [&bitStream, toNodeId](std::shared_ptr<IReplicationView> pView)
			{
				pView->SendGameNetMsgToClient(toNodeId, bitStream);
				bitStream.SetBitPos(0);
			});
		}
		else
		{
			const SSubscription* pSubscription = GetSubscriptionByNetworkNodeId(toNodeId);
			if (pSubscription != nullptr && pSubscription->pListener != nullptr)
			{
				pSubscription->pListener->SendGameNetMsgToClient(gEnv->pNetwork->GetLocalNetworkNodeId(), bitStream);
				bitStream.SetBitPos(0);
			}
		}
		break;
	}
	case EGameNetMsgSendMode::eGNMSM_SERVER_BROADCAST:
	{
		ApplyToAllViewsExcept(m_subscriptionsBitSet, 0x800, SConnectionId::LocalGameConnectionId(), [&bitStream](std::shared_ptr<IReplicationView> pView)
		{
			pView->SendGameNetMsgBroadcast(gEnv->pNetwork->GetLocalNetworkNodeId(), bitStream);
			bitStream.SetBitPos(0);
		});
		break;
	}
	default:
	{
		CryFatalError("Unhandled case for EGameNetMsgSendMode");
		break;
	}
	}
}

void CReplicationModel::RecvGameContextInfo(const char* levelName, const char* gameRules)
{
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->RecvGameContextInfo(levelName, gameRules);
	}
}

void CReplicationModel::RelayGameNetMsgToServer(IReplicationView* pSourceView, CSerializedStreamReader& reader)
{
	const SNetworkNodeId fromNodeId = pSourceView->GetRemoteNetworkNodeId();
	const EntityId fromPlayerId = pSourceView->GetClientPlayerEntityId();
	CigPODWeakPtr<const CReplicatedEntity> pPlayerRepEnt = GetReplicatedEntity(fromPlayerId);

	if (pPlayerRepEnt.IsValid())
	{
		std::shared_ptr<IReplicationView> pAuthoritativeView = pPlayerRepEnt->GetAuthoritativeHost().lock();
		if (pAuthoritativeView != nullptr)
		{
			pAuthoritativeView->SendGameNetMsgToServer(fromNodeId, fromPlayerId, *reader.m_ser);
			return;
		}
	}

	if (!gEnv->bIsService)
	{
		const SSubscription* pLocalSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
		pLocalSubscription->pListener->SendGameNetMsgToServer(fromNodeId, fromPlayerId, *reader.m_ser);
		return;
	}

	if (pPlayerRepEnt.IsValid())
	{
		const CCigBitSet<1024>& boundViews = pPlayerRepEnt->GetBoundViews();
		for (int viewIndex = boundViews.FindFirstSet(0); viewIndex < 1024; viewIndex = boundViews.FindFirstSet(viewIndex + 1))
		{
			IReplicationView* pView = m_subscriptionsArray[viewIndex].pListener.get();
			if (pView != nullptr && pView->GetRemoteHostType() == EHostType::GameServer)
			{
				pView->SendGameNetMsgToServer(fromNodeId, fromPlayerId, *reader.m_ser);
				return;
			}
		}
	}

	for (const SSubscription& subscription : m_subscriptionsArray)
	{
		if (subscription.pListener != nullptr && subscription.pListener->GetRemoteHostType() == EHostType::GameServer)
		{
			subscription.pListener->SendGameNetMsgToServer(fromNodeId, fromPlayerId, *reader.m_ser);
			return;
		}
	}

	cigTrace(
		static_cast<ESeverity>(4),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
		"Cannot Relay GameNetMsg From Client",
		"No server to receive message from client entityId:[$$], networkNodeId:[$$]",
		STraceScope::GetTraceId(),
		fromPlayerId,
		fromNodeId);
}

void CReplicationModel::RecvGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromPlayerId, CSerializedStreamReader& reader)
{
	const SSubscription* pLocalSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
	if (pLocalSubscription != nullptr)
	{
		pLocalSubscription->pListener->SendGameNetMsgToServer(fromNodeId, fromPlayerId, *reader.m_ser);
		return;
	}

	cigTrace(
		static_cast<ESeverity>(3),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"GameNetMessage To Server Received But No Game View",
		"fromNodeId=$$ fromPlayerId=$$",
		STraceScope::GetTraceId(),
		fromNodeId,
		fromPlayerId);
}

void CReplicationModel::RelayGameNetMsgToClient(IReplicationView* pSourceView, const SNetworkNodeId& toNodeId, CSerializedStreamReader& reader)
{
	const SNetworkNodeId fromNodeId = pSourceView->GetRemoteNetworkNodeId();
	if (toNodeId.IsNull())
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"Invalid GameNetMsg To Client",
			"Invalid destination specified in message from server networkNodeId:[$$]",
			STraceScope::GetTraceId(),
			fromNodeId);
		return;
	}

	const SSubscription* pSubscription = GetSubscriptionByNetworkNodeId(toNodeId);
	if (pSubscription != nullptr && pSubscription->pListener != nullptr)
	{
		pSubscription->pListener->SendGameNetMsgToClient(fromNodeId, *reader.m_ser);
		return;
	}

	cigTrace(
		static_cast<ESeverity>(4),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"Cannot Relay GameNetMsg To Client",
		"No host found with networkNodeId:[$$] as indicated in message from server networkNodeId:[$$]",
		STraceScope::GetTraceId(),
		toNodeId,
		fromNodeId);
}

void CReplicationModel::RecvGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CSerializedStreamReader& reader)
{
	if (m_pGameContextProxy != nullptr)
	{
		const SNetSenderInfo senderInfo{ fromNodeId, CNetwork::s_pThis->GetLocalClientPlayerId() };
		m_pGameContextProxy->RecvGameNetMsg(senderInfo, *reader.m_ser);
	}
}

void CReplicationModel::RelayGameNetMsgBroadcast(IReplicationView* pSourceView, CSerializedStreamReader& reader)
{
	const SNetworkNodeId fromNodeId = pSourceView->GetRemoteNetworkNodeId();
	CBitStream* pStream = reader.m_ser;
	const size_t initialBitPos = pStream->GetBitPos();

	ApplyToAllViewsExcept(m_subscriptionsBitSet, 0x800, pSourceView->GetConnectionId(), [&fromNodeId, pStream, initialBitPos](std::shared_ptr<IReplicationView> pView)
	{
		pView->SendGameNetMsgBroadcast(fromNodeId, *pStream);
		pStream->SetBitPos(initialBitPos);
	});
}

void CReplicationModel::RecvGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CSerializedStreamReader& reader)
{
	if (GetLocalHostType() == EHostType::GameServer)
	{
		const SSubscription* pLocalSubscription = GetSubscriptionByConnectionId(SConnectionId::LocalGameConnectionId());
		pLocalSubscription->pListener->SendGameNetMsgBroadcast(fromNodeId, *reader.m_ser);
	}
	else if (m_pGameContextProxy != nullptr)
	{
		const SNetSenderInfo senderInfo{ fromNodeId, CNetwork::s_pThis->GetLocalClientPlayerId() };
		m_pGameContextProxy->RecvGameNetMsg(senderInfo, *reader.m_ser);
	}
}

std::weak_ptr<IReplicationView> CReplicationModel::SendLocationResolutionRequest(const SSpawnResolutionRequest& requestData)
{
	std::shared_ptr<IReplicationView> pTargetView;
	for (const SSubscription& subscription : m_subscriptionsArray)
	{
		if (subscription.pListener != nullptr && subscription.pListener->GetRemoteHostType() == EHostType::GameServer)
		{
			const SSubscription* pSubscription = GetSubscriptionByConnectionId(subscription.pListener->GetConnectionId());
			if (pSubscription != nullptr && (pSubscription->events & 8) != 0)
			{
				pTargetView = subscription.pListener;
				break;
			}
		}
	}

	if (pTargetView == nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
			"Cannot Resolve Spawn Location",
			"No DGS available to receive the request for playerGEID:[$$] networkNodeId:[$$]",
			STraceScope::GetTraceId(),
			requestData.m_playerGEID,
			requestData.m_networkNodeId);
		return std::weak_ptr<IReplicationView>();
	}

	pTargetView->SendLocationResolutionRequest(requestData);
	return pTargetView;
}

void CReplicationModel::AssignAuthorityPostBind(std::shared_ptr<IReplicationView> pSourceView, CigPODWeakPtr<const CReplicatedEntity> pReplicationRoot)
{
	if (m_pTerritoryManagerLegacy == nullptr || pSourceView == nullptr || !pReplicationRoot.IsValid())
	{
		return;
	}

	if ((pReplicationRoot->GetFlags() & 0x2000) == 0)
	{
		std::shared_ptr<IReplicationView> pCurrentAuthority = pReplicationRoot->GetAuthoritativeHost().lock();
		if (pCurrentAuthority != pSourceView)
		{
			std::shared_ptr<IReplicationView> pTerritoryServerView = m_pTerritoryManagerLegacy->GetTerritoryServerViewForEntity(pReplicationRoot).lock();
			if (pTerritoryServerView != nullptr && pTerritoryServerView == pSourceView)
			{
				ChangeReplicatedEntityAuthority(pReplicationRoot, pTerritoryServerView, EAuthorityChangeBehavior::ReplicationGroupUpdate);
			}
		}
	}
}

void CReplicationModel::TrackAuthorityChangeForPlayers(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, std::shared_ptr<IReplicationView> pOldAuthority, std::shared_ptr<IReplicationView> pNewAuthority)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);
	CRY_ASSERT_MESSAGE(pRepEnt->IsPlayer(), "Attempting to track an entity that is not a Player");

	const SSubscription* pPlayerSubscription = GetSubscriptionByPlayerEntityId(pRepEnt->GetEntityId());
	if (pPlayerSubscription != nullptr)
	{
		const unsigned int playerConnectionIndex = pPlayerSubscription->pListener->GetConnectionId().GetIndex();
		if (pOldAuthority == pNewAuthority)
		{
			CRY_ASSERT(pNewAuthority && m_authorityToPlayerIndexMap[pNewAuthority->GetRemoteNetworkNodeId()].Test(playerConnectionIndex));
			return;
		}

		SendDebugAuthorityChangeInfo(pPlayerSubscription->pListener, pNewAuthority);

		if (pOldAuthority != nullptr)
		{
			m_authorityToPlayerIndexMap[pOldAuthority->GetRemoteNetworkNodeId()].Reset(playerConnectionIndex);
		}

		if (pNewAuthority != nullptr)
		{
			CRY_ASSERT(!m_authorityToPlayerIndexMap[pNewAuthority->GetRemoteNetworkNodeId()].Test(playerConnectionIndex));
			m_authorityToPlayerIndexMap[pNewAuthority->GetRemoteNetworkNodeId()].Set(playerConnectionIndex);
		}
	}
}

IReplicationModel::EBindIndependentlyStreamableResult CReplicationModel::RecvBindIndependentlyStreamableEntityToPlayer(EntityId entityId, EntityId playerId)
{
	CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = GetReplicatedEntity(entityId);
	if (!pConstRepEnt.IsValid())
	{
		return IReplicationModel::EBindIndependentlyStreamableResult::EntityMissing;
	}

	if ((pConstRepEnt->GetFlags() & ENTITY_FLAG_INDEPENDENTLY_STREAMABLE) == 0)
	{
		return IReplicationModel::EBindIndependentlyStreamableResult::EntityNotIndependentlyStreamable;
	}

	for (CigPODWeakPtr<const CReplicatedEntity> pAncestor = pConstRepEnt; pAncestor.IsValid(); pAncestor = pAncestor->GetParent())
	{
		if ((pAncestor->GetModifiers() & 0x400) != 0)
		{
			return IReplicationModel::EBindIndependentlyStreamableResult::EntityOrphaned;
		}
	}

	DoBindIndependentlyStreamableEntityToPlayer(CigPODWeakPtr<CReplicatedEntity>::ConstCast(pConstRepEnt), playerId);
	return IReplicationModel::EBindIndependentlyStreamableResult::Success;
}

void CReplicationModel::DoBindIndependentlyStreamableEntityToPlayer(CigPODWeakPtr<CReplicatedEntity> pRepEnt, EntityId playerId)
{
	const SSubscription* pSubscription = GetSubscriptionByPlayerEntityId(playerId);
	if (pSubscription != nullptr && pSubscription->pListener != nullptr && (pSubscription->events & 8) != 0)
	{
		std::shared_ptr<IReplicationView> pListener = pSubscription->pListener;
		const SConnectionId connId = pListener->GetConnectionId();
		if (!pRepEnt->TestBoundToView(connId))
		{
			if (pListener->BindIndependentlyStreamable(pRepEnt))
			{
				pRepEnt->SetBoundToView(connId);
			}

			for (unsigned int i = 0; i < static_cast<unsigned int>(CNetCVars::Get().net_debug_repeat_binds); ++i)
			{
				if (pListener->UnbindIndependentlyStreamable(pRepEnt))
				{
					pRepEnt->ClearBoundToView(connId);
				}

				if (pListener->BindIndependentlyStreamable(pRepEnt))
				{
					pRepEnt->SetBoundToView(connId);
				}
			}
		}
	}
}

void CReplicationModel::RecvTeleportEntity(std::shared_ptr<IReplicationView> pSourceView, SEntityTeleportParams&& params)
{
	std::weak_ptr<IReplicationView> pSourceViewWeak = pSourceView;
	m_functorQueue.Push([this, pSourceViewWeak = std::move(pSourceViewWeak), params = std::move(params)]() mutable
	{
		DoTeleportEntity(pSourceViewWeak.lock(), std::move(params));
	});
}

void CReplicationModel::DoTeleportEntity(std::shared_ptr<IReplicationView> pSourceView, SEntityTeleportParams&& params)
{
	const SConnectionId sourceConnectionId = (pSourceView != nullptr) ? pSourceView->GetConnectionId() : SConnectionId::LocalGameConnectionId();

	const CigFixedSizeFunction<24, 0, void(ESeverity, EEntityTeleportResultCode)> sendTeleportComplete =
		[this, &pSourceView, &params](ESeverity logSeverity, EEntityTeleportResultCode code)
		{
			cigTrace(
				logSeverity,
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(144) },
				"Teleport (Complete)",
				"A teleport has been completed. Code[$$]",
				STraceScope::GetTraceId(),
				static_cast<uint8_t>(code));
			if (pSourceView != nullptr)
			{
				SEntityTeleportResult result;
				result.m_requestId = params.m_requestId;
				result.m_resultCode = code;
				pSourceView->SendTeleportCompleteNotification(std::move(result));
			}
		};

	CigPODWeakPtr<CReplicatedEntity> pRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(GetReplicatedEntity(params.m_entityId));
	if (!pRepEnt.IsValid())
	{
		sendTeleportComplete(static_cast<ESeverity>(4), static_cast<EEntityTeleportResultCode>(3));
		return;
	}

	CigPODWeakPtr<CReplicatedEntity> pNewParentRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(GetReplicatedEntity(params.m_newParentId));
	if (!pNewParentRepEnt.IsValid())
	{
		sendTeleportComplete(static_cast<ESeverity>(4), static_cast<EEntityTeleportResultCode>(4));
		return;
	}

	if (!QuatTSwIsValid(params.m_newTransform))
	{
		sendTeleportComplete(static_cast<ESeverity>(4), static_cast<EEntityTeleportResultCode>(5));
		return;
	}

	CReplicatedEntity::SParentAndTransform parentAndTransform;
	parentAndTransform.m_transform = params.m_newTransform;
	parentAndTransform.m_parentId = params.m_newParentId;
	parentAndTransform.m_parentAttachId = params.m_newParentAttachId;

	unsigned int totalNumProperties = 0;
	for (const std::pair<const EntityId, std::shared_ptr<CEntitySnapshotBinary>>& overrideEntry : params.m_snapshotOverrides)
	{
		totalNumProperties += static_cast<unsigned int>(overrideEntry.second->GetNumProperties());
	}

	struct STeleportUpdate
	{
		CigPODWeakPtr<CReplicatedEntity> m_pRepEnt;
		std::vector<uint16_t, TempAllocator<uint16_t>> m_variableIndices;
		std::vector<CSerializedBuffer, TempAllocator<CSerializedBuffer>> m_variableData;
	};

	std::vector<STeleportUpdate, TempAllocator<STeleportUpdate>> teleportUpdates;
	teleportUpdates.reserve(params.m_snapshotOverrides.size());

	for (const std::pair<const EntityId, std::shared_ptr<CEntitySnapshotBinary>>& overrideEntry : params.m_snapshotOverrides)
	{
		CigPODWeakPtr<CReplicatedEntity> pOverrideRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(GetReplicatedEntity(overrideEntry.first));
		if (!pOverrideRepEnt.IsValid())
		{
			sendTeleportComplete(static_cast<ESeverity>(4), static_cast<EEntityTeleportResultCode>(6));
			return;
		}

		std::unordered_map<uint32_t, uint16_t, std::hash<uint32_t>, std::equal_to<uint32_t>, TempAllocator<std::pair<const uint32_t, uint16_t>>> variableNameToIdMap;
		std::vector<uint16_t, TempAllocator<uint16_t>> variableIndices;
		std::vector<CSerializedBuffer, TempAllocator<CSerializedBuffer>> variableData;

		const CSerializedEntityLayout& layout = pOverrideRepEnt->GetLayout();
		variableNameToIdMap.reserve(layout.GetNumVariables());
		variableIndices.reserve(totalNumProperties);
		variableData.reserve(totalNumProperties);

		for (uint16_t variableId = 0; variableId < layout.GetNumVariables(); ++variableId)
		{
			variableNameToIdMap.emplace(layout.GetVariable(variableId).m_nameHash, variableId);
		}

		CSerializedBinary& snapshotBinary = *overrideEntry.second;
		for (CSerializedBinary::iterator entryIt = snapshotBinary.begin(); entryIt != snapshotBinary.end(); ++entryIt)
		{
			std::unordered_map<uint32_t, uint16_t, std::hash<uint32_t>, std::equal_to<uint32_t>, TempAllocator<std::pair<const uint32_t, uint16_t>>>::const_iterator varIt = variableNameToIdMap.find(entryIt->first);
			if (varIt == variableNameToIdMap.end())
			{
				sendTeleportComplete(static_cast<ESeverity>(4), static_cast<EEntityTeleportResultCode>(7));
				return;
			}

			const uint16_t variableId = varIt->second;
			if (layout.GetVariable(variableId).m_typeId != entryIt->second.m_typeId)
			{
				sendTeleportComplete(static_cast<ESeverity>(4), static_cast<EEntityTeleportResultCode>(8));
				return;
			}

			variableIndices.push_back(variableId);
			variableData.push_back(std::move(entryIt->second.m_buffer));
		}

		teleportUpdates.emplace_back(STeleportUpdate{ pOverrideRepEnt, std::move(variableIndices), std::move(variableData) });
	}

	sendTeleportComplete(static_cast<ESeverity>(5), static_cast<EEntityTeleportResultCode>(0));

	if (pRepEnt->IsPlayer())
	{
		m_pStreamingBubbleManager->UpdatePlayerInstanceId(pRepEnt->GetEntityId(), EPlayerInstanceSlot::ePIS_MainInstance, INVALID_ENTITYID);
		m_pStreamingBubbleManager->UpdatePlayerInstanceId(pRepEnt->GetEntityId(), EPlayerInstanceSlot::ePIS_EntryInstance, INVALID_ENTITYID);
	}

	StreamingUnbindFromViews(pRepEnt, pRepEnt->GetBoundViews() & ~m_subscriptionsForAllBatchesBitSet);

	for (const STeleportUpdate& teleportUpdate : teleportUpdates)
	{
		const bool updated = teleportUpdate.m_pRepEnt->OverrideVariables(SConnectionId(), teleportUpdate.m_variableIndices, teleportUpdate.m_variableData);
		if (updated && teleportUpdate.m_pRepEnt.IsValid())
		{
			QueueToNetworkDirtyEntity(teleportUpdate.m_pRepEnt, 0x800);
		}
	}

	CReplicatedEntity::SParentUpdateParams parentUpdateParams;
	parentUpdateParams.m_pParentRepEnt = pNewParentRepEnt;
	parentUpdateParams.m_parentAndTransform = &parentAndTransform;
	parentUpdateParams.m_dirtyFlags = 0x1E;
	parentUpdateParams.m_updateDirtyPropertySequenceNumbers = true;

	const uint16_t changedFlags = pRepEnt->UpdateParentChildRelation(sourceConnectionId, parentUpdateParams, this);
	if ((changedFlags & 0xD3) != 0)
	{
		pRepEnt->UpdateStarHash(m_pStarHashService);
	}

	if ((pRepEnt->GetModifiers() & 0x800) == 0)
	{
		QueuePotentialViewBindChange(pRepEnt);
	}
}

void CReplicationModel::RecvTeleportCompleteNotification(SEntityTeleportResult&& result)
{
	const unsigned int localConnIndex = SConnectionId::LocalGameConnectionId().GetIndex();
	std::shared_ptr<IReplicationView> pLocalView = m_subscriptionsArray[localConnIndex].pListener;
	if (pLocalView != nullptr)
	{
		pLocalView->SendTeleportCompleteNotification(std::move(result));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(144) },
			"Teleport Notification (No Game)",
			"Received a teleport notification but we do not have a game to notify. RequestId[$$] Result[$$]",
			STraceScope::GetTraceId(),
			result.m_requestId,
			static_cast<unsigned int>(result.m_resultCode));
	}
}

void CReplicationModel::SendUpdateBubbleRemove(const SCachedStreamingBubble& bubble, const CCigBitSet<1024> unbindingViews)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);
	ApplyToViewsSkipInvalid(unbindingViews, 0x400, [&bubble](std::shared_ptr<IReplicationView> pView)
	{
		pView->SendUpdateBubbleRemove(bubble.m_uuid);
	});
}

void CReplicationModel::RecvBubbleCreate(SActiveStreamingBubble&& bubble, std::weak_ptr<IReplicationView> pViewWeak)
{
	if (bubble.m_uuid.hipart == 0 && bubble.m_uuid.lopart == 0)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
			"Streaming Bubble Invalid (Create)",
			"A streaming bubble must have a valid id to be created",
			STraceScope::GetTraceId());
	}
	else if (m_pStreamingBubbleManager != nullptr)
	{
		m_pStreamingBubbleManager->CreateStreamingBubble(std::move(bubble), std::move(pViewWeak));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
			"Streaming Bubble Manager Null (Create)",
			"The streaming bubble manager has not been initialized, streaming bubbles cannot be replicated to this host",
			STraceScope::GetTraceId());
	}
}

void CReplicationModel::RecvBubbleUpdate(SActiveStreamingBubble&& bubble)
{
	if (bubble.m_uuid.hipart == 0 && bubble.m_uuid.lopart == 0)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
			"Streaming Bubble Invalid (Update)",
			"A streaming bubble must have a valid id to be changed",
			STraceScope::GetTraceId());
	}
	else if (m_pStreamingBubbleManager != nullptr)
	{
		m_pStreamingBubbleManager->UpdateStreamingBubble(std::move(bubble));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
			"Streaming Bubble Manager Null (Update)",
			"The streaming bubble manager has not been initialized, streaming bubbles cannot be replicated to this host",
			STraceScope::GetTraceId());
	}
}

void CReplicationModel::RecvBubbleRemove(CryGUID&& bubbleId)
{
	if (bubbleId.hipart == 0 && bubbleId.lopart == 0)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
			"Streaming Bubble Invalid (Remove)",
			"A streaming bubble must have a valid id to be removed",
			STraceScope::GetTraceId());
	}
	else if (m_pStreamingBubbleManager != nullptr)
	{
		m_pStreamingBubbleManager->RemoveStreamingBubble(bubbleId);
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
			"Streaming Bubble Manager Null (Remove)",
			"The streaming bubble manager has not been initialized, streaming bubbles cannot be replicated to this host",
			STraceScope::GetTraceId());
	}
}

void CReplicationModel::SendBlockGameSimulationPause(CigPODWeakPtr<const CReplicatedEntity> pPlayerRepEnt)
{
	CigPODWeakPtr<CReplicatedEntity> pMutableRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(pPlayerRepEnt);
	if (pPlayerRepEnt->IsPlayer())
	{
		if (!pPlayerRepEnt->IsGameSimulationBlocked())
		{
			pMutableRepEnt->SetGameSimulationBlocked(true);
			const SSubscription* pSub = GetSubscriptionByPlayerEntityId(pPlayerRepEnt->GetEntityId());
			if (pSub != nullptr)
			{
				std::shared_ptr<IReplicationView> pListener = pSub->pListener;
				if (pListener != nullptr)
				{
					pListener->SendBlockGameSimulationPause();
					SendDebugAuthorityChangeInfo(pListener, std::shared_ptr<IReplicationView>());
				}
			}
		}
	}
}

void CReplicationModel::SendBlockGameSimulationResume(CigPODWeakPtr<CReplicatedEntity> pPlayerRepEnt)
{
	if (pPlayerRepEnt->IsGameSimulationBlocked())
	{
		pPlayerRepEnt->SetGameSimulationBlocked(false);
		const SSubscription* pSub = GetSubscriptionByPlayerEntityId(pPlayerRepEnt->GetEntityId());
		if (pSub != nullptr)
		{
			std::shared_ptr<IReplicationView> pListener = pSub->pListener;
			if (pListener != nullptr)
			{
				pListener->SendBlockGameSimulationResume();
			}
		}
	}
}

void CReplicationModel::RecvBlockGameSimulation(bool shouldBlock)
{
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->BlockGameSimulation(shouldBlock);
	}
}

void CReplicationModel::QueueTimer(const CTimeValue delay, CigFixedSizeFunction<192, 0, void(CTimeValue)>&& callback)
{
	m_timer.AddTimer(gEnv->pTimer->GetAsyncTime() + delay, std::move(callback));
}

void CReplicationModel::RecvUnbindIndependentlyStreamableEntityFromPlayer(EntityId entityId, EntityId playerId)
{
	CigPODWeakPtr<CReplicatedEntity> pRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(GetReplicatedEntity(entityId));
	if (pRepEnt.IsValid())
	{
		if (pRepEnt->IsIndependentlyStreamable())
		{
			DoUnbindIndependentlyStreamableEntityFromPlayer(pRepEnt, playerId);
		}
	}
}

void CReplicationModel::DoUnbindIndependentlyStreamableEntityFromPlayer(CigPODWeakPtr<CReplicatedEntity> pRepEnt, EntityId playerId)
{
	const SSubscription* pSub = GetSubscriptionByPlayerEntityId(playerId);
	if (pSub != nullptr && pSub->pListener != nullptr)
	{
		std::shared_ptr<IReplicationView> pListener = pSub->pListener;
		const SConnectionId connId = pListener->GetConnectionId();
		if (pRepEnt->TestBoundToView(connId))
		{
			if (pListener->UnbindIndependentlyStreamable(pRepEnt))
			{
				pRepEnt->ClearBoundToView(connId);
				if (connId == SConnectionId::LocalGameConnectionId())
				{
					pRepEnt->ClearLocalBindTime();
				}

				std::shared_ptr<IReplicationView> pAuthoritativeView = pRepEnt->GetAuthoritativeHost().lock();
				if (pAuthoritativeView != nullptr && pAuthoritativeView->GetConnectionId() == connId)
				{
					SetEntityAuthoritativeHost(pRepEnt, std::weak_ptr<IReplicationView>());
				}

				if (IsFullyStreamedOut(pRepEnt))
				{
					pRepEnt->ClearForceStreamedFlags();
				}
			}

			for (unsigned int repeatIndex = 0; repeatIndex < CNetCVars::Get().net_debug_repeat_unbinds; ++repeatIndex)
			{
				if (pListener->BindIndependentlyStreamable(pRepEnt))
				{
					pRepEnt->SetBoundToView(connId);
				}
				if (pListener->UnbindIndependentlyStreamable(pRepEnt))
				{
					pRepEnt->ClearBoundToView(connId);
				}
			}
		}
	}
}

bool CReplicationModel::ReportMalformedOCs(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	CCigScopeProfiler scopeProfiler("Validate OC socpak variable");

	if (gEnv->pGame != nullptr)
	{
		if (gEnv->bEditor && !gEnv->bEditorGameMode)
		{
			return false;
		}
	}
	else if (gEnv->bEditor)
	{
		return false;
	}

	if (CNetCVars::Get().net_entity_graph_reject_malformed_ocs <= 0)
	{
		return false;
	}

	if ((pRepEnt->GetFlags() & 0x1800u) != 0x1000u)
	{
		return false;
	}

	if (!pRepEnt->HasObjectContainerComponent())
	{
		return false;
	}

	const uint16_t variableIndex = pRepEnt->GetLayout().FindVariable(0xFFA1BCE6u);
	if (variableIndex == 0xFFFFu)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"Rejected Malformed OC (Missing File Name Path)",
			"$$ (id=$$) has an ObjectContainer component but doesn't specify a filename path. Entity has been rejected",
			STraceScope::GetTraceId(),
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityId());
	}
	else
	{
		const CSerializedEntityLayout::SVariable& variable = pRepEnt->GetLayout().GetVariable(variableIndex);
		if (variable.m_typeId == GetSerializedTypeId<uint32_t>())
		{
			const uint8_t* pBuffer = variable.m_buffer.data();
			const size_t bufferBits = variable.m_buffer.size() * 8;
			CBitStream stream(const_cast<uint8_t*>(pBuffer), bufferBits, false);
			uint32_t socpakPathHash = 0;
			stream.Read(socpakPathHash);
			const bool readComplete = stream.IsAtEnd();
			if (readComplete && socpakPathHash != 0)
			{
				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
					"Accepted Well Formed OC",
					"$$ (id=$$) has an ObjectContainer component and does specify a filename path. Entity has been accepted into the Replication Layer",
					STraceScope::GetTraceId(),
					pRepEnt->GetEntityClassName(),
					pRepEnt->GetEntityId());
				return false;
			}
		}

		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"Rejected Malformed OC (Empty Snapshot)",
			"$$ (id=$$) has an ObjectContainer component but doesn't have valid snapshot data. Entity has been rejected",
			STraceScope::GetTraceId(),
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityId());
	}

	return CNetCVars::Get().net_entity_graph_reject_malformed_ocs > 1;
}

bool CReplicationModel::ValidateAndFixEntityFlags(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (!pRepEnt->IsLocalEntity())
	{
		if (pRepEnt->GetEntityId().GetValue() - 1ULL > 0x2E90CF4B7EULL
			&& pRepEnt->GetParentId() == 0
			&& pRepEnt->GetEntityId() != EntityId(static_cast<uint64_t>(-4)))
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Replicated Parent Missing",
				"Only the root replicated entity is allowed to not have a parent entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
				pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
			return false;
		}

		if ((pRepEnt->GetParentId() == 0) != (pRepEnt->GetParentAttachId() == 0))
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Replicated Parent Info Invalid",
				"Replicated entities must have both parentId and parentAttachId or neither entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
				pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
			return false;
		}

		if (!gEnv->bEditor)
		{
			pRepEnt->ResetIsEditorEntity();
		}

		pRepEnt->ResetFlag(0x1000000u);

		if ((pRepEnt->GetFlags() & 0x800u) != 0)
		{
			pRepEnt->ResetFlag(0x1000u);
		}

		if ((pRepEnt->GetFlags() & 0x1800u) != 0x1000u)
		{
			pRepEnt->ResetRuntimeFlag(0x800u);
		}

		if (!pRepEnt->IsIndependentlyStreamable())
		{
			return true;
		}

		if (pRepEnt->IsUnstreamable())
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Unstreamable Independently Streamable",
				"Independently Streamable entities can not be unstreamable: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
				pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
		}
		else
		{
			if ((pRepEnt->GetFlags() & 0x1800u) == 0x1000u)
			{
				return true;
			}

			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Non-Replicated Independently Streamable",
				"Independently Streamable entities must be replication roots: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
				pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
		}

		pRepEnt->ResetIsIndependentlyStreamable();
		return true;
	}

	cigTrace(
		static_cast<ESeverity>(3),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
		"Local Replicated Entity",
		"Cannot have a Local Replicated Entity: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
		STraceScope::GetTraceId(),
		pRepEnt->GetEntityId(),
		pRepEnt->GetEntityClassName(),
		pRepEnt->GetEntityClassCRC(),
		pRepEnt->GetParentAttachId(),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
		pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
	return false;
}

bool CReplicationModel::ValidateAndFixParentAttachments(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (!pRepEnt.IsValid())
	{
		return true;
	}

	CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pRepEnt->GetParent();
	if (!pParentRepEnt.IsValid())
	{
		return true;
	}

	if (pRepEnt->GetParentAttachId() == 1186995890u && !pParentRepEnt->IsZoneHost())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
			"Zone Attached But Parent Not Zone Host",
			"Zone attached entities must have a zone host as their parent: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$ parentClass=\"$$\" parentCRC=$$ parentFlags=$$",
			STraceScope::GetTraceId(),
			pRepEnt->GetEntityId(),
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityClassCRC(),
			pRepEnt->GetParentAttachId(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
			pRepEnt->GetParentId(),
			pParentRepEnt->GetEntityClassName(),
			pParentRepEnt->GetEntityClassCRC(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pParentRepEnt->GetFlags()), "ParentFlags"));
		pRepEnt->SetParentAttachId(649247729u);
	}

	if (pParentRepEnt->IsUnstreamable() == pRepEnt->IsUnstreamable())
	{
		if (pRepEnt->IsUnstreamable())
		{
			if (!pRepEnt->IsStreamingRoot())
			{
				return true;
			}
			if (pRepEnt->GetParentAttachId() == 1186995890u)
			{
				return true;
			}
		}
		else
		{
			if (!pRepEnt->IsStreamingRoot())
			{
				return true;
			}
			if (pRepEnt->CanBeStreamingRoot())
			{
				return true;
			}

			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Invalid Streaming Root",
				"Streaming group roots must be parented by an unstreamable entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$ parentClass:\"$$\" parentCRC:$$ parentFlags:$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
				pRepEnt->GetParentId(),
				pParentRepEnt->GetEntityClassName(),
				pParentRepEnt->GetEntityClassCRC(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pParentRepEnt->GetFlags()), "ParentFlags"));
		}

		pRepEnt->ResetIsStreamingRoot();
		return true;
	}

	if (pRepEnt->IsUnstreamable())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
			"Streamable Has Unstreamable Child",
			"Unstreamable entities must have an unstreamable parent or no parent at all: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$ parentClass=\"$$\" parentCRC=$$ parentFlags=$$",
			STraceScope::GetTraceId(),
			pRepEnt->GetEntityId(),
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityClassCRC(),
			pRepEnt->GetParentAttachId(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
			pRepEnt->GetParentId(),
			pParentRepEnt->GetEntityClassName(),
			pParentRepEnt->GetEntityClassCRC(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pParentRepEnt->GetFlags()), "ParentFlags"));
		pRepEnt->RemoveFlags(ENTITY_FLAG_NOT_STREAMABLE);
		return true;
	}

	if (pRepEnt->IsStreamingRoot())
	{
		return true;
	}

	if (pRepEnt->CanBeStreamingRoot())
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
			"Invalid Parent Streamable",
			"Streamable entities must have a streamable parent unless the entity is also a streaming group root. entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$ parentClass:\"$$\" parentCRC:$$ parentFlags:$$",
			STraceScope::GetTraceId(),
			pRepEnt->GetEntityId(),
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityClassCRC(),
			pRepEnt->GetParentAttachId(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
			pRepEnt->GetParentId(),
			pParentRepEnt->GetEntityClassName(),
			pParentRepEnt->GetEntityClassCRC(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pParentRepEnt->GetFlags()), "ParentFlags"));
		pRepEnt->SetIsStreamingRoot();
		return true;
	}

	CigPODWeakPtr<const CReplicatedEntity> pGrandParentRepEnt = pParentRepEnt->GetParent();
	CryStackStringT<char, 512> captureDebugData;
	captureDebugData.Format(
		"pRepEnt=0x%llx points to %p, parent=0x%llx points to %p, grandparent=0x%llxpoints to %p",
		pRepEnt,
		pRepEnt.get(),
		pParentRepEnt,
		pParentRepEnt.get(),
		pGrandParentRepEnt,
		pGrandParentRepEnt.get());

	cigTrace(
		static_cast<ESeverity>(2),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
		"Missing Replication Root Flag (Create)",
		"Streamable entities with unstreamable parents must be replication roots. entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$ parentClass=\"$$\" parentCRC=$$ parentFlags=$$",
		STraceScope::GetTraceId(),
		pRepEnt->GetEntityId(),
		pRepEnt->GetEntityClassName(),
		pRepEnt->GetEntityClassCRC(),
		pRepEnt->GetParentAttachId(),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetFlags()), "Flags"),
		pRepEnt->GetParentId(),
		pParentRepEnt->GetEntityClassName(),
		pParentRepEnt->GetEntityClassCRC(),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pParentRepEnt->GetFlags()), "ParentFlags"));

	captureDebugData.clear();

	if ((pRepEnt->GetFlags() & ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED) == 0)
	{
		pRepEnt->SetIsStreamingRoot();
		pRepEnt->AddFlags(ENTITY_FLAG_REPLICATION_ROOT);
		return true;
	}

	return false;
}

void CReplicationModel::RejectEntity(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, SInventoryId inventoryId)
{
	STraceAutoScope traceScope(STraceContext::type_lazy{});

	if (pRootRepEnt.IsValid())
	{
		const bool canBeBuriedOrStowed = pRootRepEnt->CanBeBuriedOrStowed();
		const bool shouldBury = gEnv->IsEditing() || (canBeBuriedOrStowed && !pRootRepEnt->IsPlayer());

		if (inventoryId == SInventoryId::INVALID)
		{
			const EntityId ownerId = pRootRepEnt->GetOwnership().m_ownerId;
			if (canBeBuriedOrStowed && ownerId != EntityId(0))
			{
				inventoryId = SInventoryId::PlayerInventory(ownerId);
			}
			else if (pRootRepEnt->IsPlayer())
			{
				inventoryId = SInventoryId::PlayerInventory(pRootRepEnt->GetEntityId());
			}
		}

		const SReplicatedEntityLookupId lookupId = pRootRepEnt->GetReplicatedEntityLookupId();
		const char* sAction = (canBeBuriedOrStowed && inventoryId != SInventoryId::INVALID)
			? "stowed"
			: (shouldBury ? "buried" : "destroyed");

		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"RejectEntity",
			"ReplicatedEntityentityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ has been rejected and it is being $$.",
			STraceScope::GetTraceId(),
			pRootRepEnt->GetEntityId(),
			static_cast<unsigned int>(lookupId.m_index),
			static_cast<unsigned int>(lookupId.m_salt),
			pRootRepEnt->GetEntityClassName(),
			pRootRepEnt->GetEntityClassCRC(),
			cigTraceFld_text<cigTraceFldDef_Type>(sAction));

		if (canBeBuriedOrStowed && inventoryId != SInventoryId::INVALID)
		{
			SStowRequest stowRequest;
			stowRequest.inventoryId = inventoryId;
			DoStow(pRootRepEnt, std::move(stowRequest), pRootRepEnt->GetEntityId());
		}
		else if (shouldBury)
		{
			DoBury(pRootRepEnt->GetEntityId(), pRootRepEnt);
		}
		else if (pRootRepEnt.IsValid())
		{
			std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> destroyList;
			pRootRepEnt->SetIsRemoving();
			destroyList.emplace_back(pRootRepEnt);
			pRootRepEnt->ForEachChildRecursive([&destroyList](CigPODWeakPtr<CReplicatedEntity> pChildRepEnt) -> void
			{
				if (pChildRepEnt.IsValid())
				{
					pChildRepEnt->SetIsRemoving();
					destroyList.emplace_back(pChildRepEnt);
				}
			});
			DestroyReplicatedEntities(destroyList);
		}
	}
}

bool CReplicationModel::AdjustStreamingRadius(CigPODWeakPtr<CReplicatedEntity> pRepEnt, double radius, Vec3_tpl<double> center)
{
	const double centerLengthSquared = center.GetLengthSquared();
	const double radiusDelta = pRepEnt->GetStreamingGroupRadius().Get() - radius;
	if (radiusDelta < 0.0 || sqr(radiusDelta) < centerLengthSquared)
	{
		const double newRadius = std::sqrt(centerLengthSquared) + radius;
		CRY_ASSERT(pRepEnt->SetStreamingGroupRadius(newRadius));
		return true;
	}

	return false;
}

void CReplicationModel::RegisterEntityHierarchy(CigPODWeakPtr<CReplicatedEntity> pRepEnt, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& invalidEntitiesInOut)
{
	CIG_PROFILE_SCOPE("RegisterEntityHierarchy");

	CigPODWeakPtr<CReplicatedEntity> pForceStreamedOutRoot;
	bool parentChainForceStreamedOut = false;

	if (m_pSelectiveOCStreamingManager != nullptr)
	{
		for (CigPODWeakPtr<CReplicatedEntity> pParentRepEnt = pRepEnt->GetParent(); pParentRepEnt.IsValid(); pParentRepEnt = pParentRepEnt->GetParent())
		{
			if (pParentRepEnt->IsUnstreamable())
			{
				break;
			}
			if (pParentRepEnt->IsForceStreamedOut())
			{
				pForceStreamedOutRoot = pParentRepEnt;
				parentChainForceStreamedOut = true;
			}
		}
	}

	eastl::stack<SStarHashsableStackEntry> starHashableStack;

	CigFixedSizeFunction<32, 0, void(CigPODWeakPtr<CReplicatedEntity>, const bool, bool, eastl::stack<SStarHashsableStackEntry>&)> recurse =
		[this, &invalidEntitiesInOut, &recurse](
			CigPODWeakPtr<CReplicatedEntity> pNodeRepEnt,
			const bool hasExternalParent,
			bool branchForceStreamedOut,
			eastl::stack<SStarHashsableStackEntry>& starHashableStackInOut) -> void
	{
		if (pNodeRepEnt->IsRemoving())
		{
			return;
		}

		CRY_ASSERT_MESSAGE(pNodeRepEnt->GetReplicatedEntityLookupId() == SReplicatedEntityLookupId::INVALID_LOOKUPID, "Entity already registered");

		const SReplicatedEntityLookupId lookupId = m_replicatedEntityLookupIdManager.Allocate();
		if (lookupId == SReplicatedEntityLookupId::INVALID_LOOKUPID)
		{
			invalidEntitiesInOut.push_back(pNodeRepEnt);
			return;
		}

		pNodeRepEnt->SetReplicatedEntityLookupId(lookupId);

		CReplicatedEntityStreamingMetrics::Get().OnReplicatedEntityCreated(pNodeRepEnt, GetLocalHostType());

		if (pNodeRepEnt->GetEntityId() == EntityId(-4))
		{
			m_pRootReplicatedEntity = pNodeRepEnt;
		}

		bool forceStreamOut = branchForceStreamedOut;
		if (m_pSelectiveOCStreamingManager != nullptr && pNodeRepEnt->IsReplicationRoot())
		{
			if (m_pSelectiveOCStreamingManager->OnEntityCreated(pNodeRepEnt) == ESelectiveStreamingMode::ForceStreamOut)
			{
				forceStreamOut = true;
			}
		}

		if (pNodeRepEnt->IsStreamingRoot()
			&& pNodeRepEnt->GetParent().IsValid()
			&& pNodeRepEnt->GetParent()->IsUnstreamable()
			&& CNetCVars::Get().net_force_stream_in_mission_entities != 0)
		{
			if (std::find(m_alwaysStreamedInEntityClasses.begin(), m_alwaysStreamedInEntityClasses.end(), pNodeRepEnt->GetEntityClassCRC()) != m_alwaysStreamedInEntityClasses.end())
			{
				pNodeRepEnt->AddFlags(ENTITY_FLAG_EDITOR_UNREMOVABLE);
			}
		}

		if (pNodeRepEnt->IsIndependentlyStreamable())
		{
			m_independentlyStreamables.emplace(pNodeRepEnt);
			if (gEnv->bDedicated)
			{
				m_entitySubscriptionServiceClient->NotifyIndependentlyStreamableEntityRegistered(pNodeRepEnt->GetEntityId());
			}
		}

		if (pNodeRepEnt->IsPlayer())
		{
			if (m_entitySubscriptionServiceClient != nullptr)
			{
				m_entitySubscriptionServiceClient->OnPlayerAddedToReplicationLayer(pNodeRepEnt->GetEntityId());
			}
			if (m_missionServiceClient != nullptr)
			{
				m_missionServiceClient->OnPlayerAddedToReplicationLayer(pNodeRepEnt->GetEntityId());
			}
		}

		if (m_pTerritoryManager != nullptr && pNodeRepEnt->IsReplicationRoot())
		{
			m_pTerritoryManager->OnReplicationRootAdded(pNodeRepEnt);
		}

		if (pNodeRepEnt->GetAutoStowPolicy() != nullptr && pNodeRepEnt->GetAutoStowPolicy()->m_autoPolicy != SAutoStowPolicy::EPolicy::NONE)
		{
			AddAutoStowPolicyTimers(eastl::span<CigPODWeakPtr<CReplicatedEntity>>(&pNodeRepEnt, 1));
		}

		if (!forceStreamOut)
		{
			if (pNodeRepEnt->IsForceStreamedIn() && !pNodeRepEnt->IsRemoving())
			{
				QueueViewBindChange(pNodeRepEnt, CCigBitSet<1024>());
			}
			else if (hasExternalParent && pNodeRepEnt->IsUnstreamable() && m_currentState >= eCVS_ReplicateUnstreamables)
			{
				QueueViewBindChange(pNodeRepEnt, m_subscriptionsForUnstreamables);
			}
			else if (pNodeRepEnt->IsStreamingRoot())
			{
				QueueViewBindChange(pNodeRepEnt, m_subscriptionsForAllBatchesBitSet);
			}
			else if (hasExternalParent)
			{
				QueuePotentialViewBindChange(pNodeRepEnt);
			}
		}

		const bool isStarHashable = (m_pStarHashService != nullptr) && pNodeRepEnt->IsStarHashable();
		if (isStarHashable)
		{
			if (pNodeRepEnt->GetStreamingGroupRadius().Get() == 0.0)
			{
				const float defaultRadius = std::abs(CNetCVars::Get().net_streaming_radius_default);
				if (!pNodeRepEnt->SetStreamingGroupRadius(static_cast<double>(defaultRadius)))
				{
					CRY_ASSERT_MESSAGE(false, "net_streaming_radius_default is invalid");
				}
			}

			if (!forceStreamOut)
			{
				pNodeRepEnt->UpdateStarHash(m_pStarHashService);
			}

			if (!starHashableStackInOut.empty())
			{
				SStarHashsableStackEntry& topEntry = starHashableStackInOut.top();
				Vec3_tpl<double> center(0.0, 0.0, 0.0);
				for (CigPODWeakPtr<CReplicatedEntity> pAncestor = pNodeRepEnt; pAncestor != topEntry.m_pStarHashsable; pAncestor = pAncestor->GetParent())
				{
					center = pAncestor->GetTransform().Get() * center;
				}
				const bool adjusted = AdjustStreamingRadius(topEntry.m_pStarHashsable, pNodeRepEnt->GetStreamingGroupRadius().Get(), center);
				topEntry.m_radiusModified = topEntry.m_radiusModified || adjusted;
			}

			starHashableStackInOut.push({ pNodeRepEnt, false });
		}

		pNodeRepEnt->ForEachChild([&recurse, forceStreamOut, &starHashableStackInOut](CigPODWeakPtr<CReplicatedEntity> pChildRepEnt) -> void
		{
			if (pChildRepEnt.IsValid())
			{
				recurse(pChildRepEnt, false, forceStreamOut, starHashableStackInOut);
			}
		});

		if (isStarHashable)
		{
			CRY_ASSERT(starHashableStackInOut.top().m_pStarHashsable == pNodeRepEnt);
			const bool radiusModified = starHashableStackInOut.top().m_radiusModified;
			starHashableStackInOut.pop();
			if (radiusModified)
			{
				if (!forceStreamOut)
				{
					pNodeRepEnt->UpdateStarHash(m_pStarHashService);
				}

				if (!starHashableStackInOut.empty())
				{
					SStarHashsableStackEntry& topEntry = starHashableStackInOut.top();
					Vec3_tpl<double> center(0.0, 0.0, 0.0);
					for (CigPODWeakPtr<CReplicatedEntity> pAncestor = pNodeRepEnt; pAncestor != topEntry.m_pStarHashsable; pAncestor = pAncestor->GetParent())
					{
						center = pAncestor->GetTransform().Get() * center;
					}
					const bool adjusted = AdjustStreamingRadius(topEntry.m_pStarHashsable, pNodeRepEnt->GetStreamingGroupRadius().Get(), center);
					topEntry.m_radiusModified = topEntry.m_radiusModified || adjusted;
				}
			}
		}
	};

	recurse(pRepEnt, true, parentChainForceStreamedOut, starHashableStack);

	CRY_ASSERT(starHashableStack.empty());

	if (m_pStarHashService != nullptr && pRepEnt->IsStarHashable())
	{
		const double targetRadius = pRepEnt->GetStreamingGroupRadius().Get();
		Vec3_tpl<double> center(0.0, 0.0, 0.0);
		CigPODWeakPtr<CReplicatedEntity> pCurrentRepEnt = pRepEnt;
		CigPODWeakPtr<CReplicatedEntity> pParentRepEnt = pRepEnt->GetParent();
		bool branchForceStreamedOut = parentChainForceStreamedOut;

		while (pParentRepEnt.IsValid())
		{
			CRY_ASSERT(!pCurrentRepEnt->IsOrphanRoot());

			center = pCurrentRepEnt->GetTransform().Get() * center;

			if (!pParentRepEnt->IsForceStreamedOut())
			{
				if (pParentRepEnt->IsUnstreamable()
					|| (!pParentRepEnt->IsForceStreamedIn()
						&& !pParentRepEnt->IsIndependentlyStreamable()
						&& pParentRepEnt->CanBeStreamingRoot()
						&& pParentRepEnt->IsStreamingRoot()))
				{
					if (!AdjustStreamingRadius(pParentRepEnt, targetRadius, center))
					{
						break;
					}

					if (!branchForceStreamedOut)
					{
						pParentRepEnt->UpdateStarHash(m_pStarHashService);
						pParentRepEnt->UpdateDirtyPropertySequenceNumbers(SConnectionId(), 1 << 7, false);
						QueueToNetworkDirtyEntity(pParentRepEnt, 1 << 7);
					}
				}
			}

			if (pForceStreamedOutRoot == pCurrentRepEnt)
			{
				pForceStreamedOutRoot.Reset();
				branchForceStreamedOut = false;
			}

			pCurrentRepEnt = pParentRepEnt;
			pParentRepEnt = pParentRepEnt->GetParent();
		}
	}
}

void CReplicationModel::RehookOrphanEntities(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entitiesToCreate, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& invalidEntitiesInOut)
{
	if (!m_orphanedEntitiesByMissingParentId.empty())
	{
		for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : entitiesToCreate)
		{
			if (pRepEnt.IsValid())
			{
				cig::phmap_adapter::flat_hash_map<EntityId, eastl::vector<SOrphanRejectionInfo, eastl::allocator>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator it = m_orphanedEntitiesByMissingParentId.find(pRepEnt->GetEntityId());
				if (it != m_orphanedEntitiesByMissingParentId.end())
				{
					for (SOrphanRejectionInfo& rejectionInfo : it->second)
					{
						if (rejectionInfo.m_pOrphanRepEnt.IsValid())
						{
							CRY_ASSERT(!rejectionInfo.m_pOrphanRepEnt->GetParent());
							CRY_ASSERT(rejectionInfo.m_pOrphanRepEnt->GetParentId() == pRepEnt->GetEntityId());
							CRY_ASSERT(rejectionInfo.m_pOrphanRepEnt->IsOrphanRoot());

							rejectionInfo.m_pOrphanRepEnt->SetParent(pRepEnt, false);
							rejectionInfo.m_pOrphanRepEnt->ResetIsOrphanRoot();

							cigTrace(
								static_cast<ESeverity>(5),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
								"Adopted Orphan Entity",
								"Parent found for previously orphaned entity: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
								STraceScope::GetTraceId(),
								rejectionInfo.m_pOrphanRepEnt->GetEntityId(),
								rejectionInfo.m_pOrphanRepEnt->GetEntityClassName(),
								rejectionInfo.m_pOrphanRepEnt->GetEntityClassCRC(),
								rejectionInfo.m_pOrphanRepEnt->GetParentAttachId(),
								cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", rejectionInfo.m_pOrphanRepEnt->GetFlags() },
								rejectionInfo.m_pOrphanRepEnt->GetParent().IsValid() ? rejectionInfo.m_pOrphanRepEnt->GetParent()->GetEntityId() : rejectionInfo.m_pOrphanRepEnt->GetParentId());

							if (!ValidateAndFixParentAttachments(rejectionInfo.m_pOrphanRepEnt))
							{
								invalidEntitiesInOut.push_back(rejectionInfo.m_pOrphanRepEnt);
							}
						}
					}

					m_orphanedEntitiesByMissingParentId.erase(it);
				}
			}
		}
	}
}

size_t CReplicationModel::ProcessEntitiesWithExternalRoots(const SInventoryId& inventoryId, size_t maxExternalRoots, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& entitiesToCreateInOut, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& invalidEntitiesInOut)
{
	size_t numExternalRoots = std::min(maxExternalRoots, entitiesToCreateInOut.size());
	size_t index = 0;

	while (index < numExternalRoots)
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt = entitiesToCreateInOut[index];
		if (!pRepEnt.IsValid())
		{
			--numExternalRoots;
			std::swap(entitiesToCreateInOut[index], entitiesToCreateInOut[numExternalRoots]);
			std::swap(entitiesToCreateInOut[numExternalRoots], entitiesToCreateInOut.back());
			entitiesToCreateInOut.pop_back();
			continue;
		}

		if (pRepEnt->GetParent().IsValid())
		{
			--numExternalRoots;
			std::swap(entitiesToCreateInOut[index], entitiesToCreateInOut[numExternalRoots]);
			continue;
		}

		if (pRepEnt->GetEntityId() == EntityId(static_cast<uint64_t>(-4)))
		{
			++index;
			continue;
		}

		const EntityId parentId = pRepEnt->GetParentId();
		CigPODWeakPtr<CReplicatedEntity> pParentRepEnt = CigPODWeakPtr<CReplicatedEntity>::ConstCast(GetReplicatedEntity(parentId));
		if (!pParentRepEnt.IsValid())
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Orphaned Entity",
				"Entity added to RL but parent is missing: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", pRepEnt->GetFlags() },
				pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());

			CRY_ASSERT(pRepEnt->IsReplicationRoot());
			pRepEnt->SetIsOrphanRoot();

			std::pair<cig::phmap_adapter::flat_hash_map<EntityId, eastl::vector<SOrphanRejectionInfo, eastl::allocator>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator, bool> emplaceResult = m_orphanedEntitiesByMissingParentId.try_emplace(parentId);
			if (emplaceResult.second)
			{
				const STraceId traceId = STraceScope::GetTraceId();
				CTimeValue rejectionDelay;
				rejectionDelay.SetSeconds(m_config->missing_parent_rejection_delay.m_value);
				m_timer.AddTimer(
					gEnv->pTimer->GetAsyncTime() + rejectionDelay,
					[this, parentId, traceId](CTimeValue queuedAsyncExpiryTime)
					{
						cig::phmap_adapter::flat_hash_map<EntityId, eastl::vector<SOrphanRejectionInfo, eastl::allocator>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator it = m_orphanedEntitiesByMissingParentId.find(parentId);
						if (it != m_orphanedEntitiesByMissingParentId.end())
						{
							STraceScope traceScope(traceId);

							cigTrace(
								static_cast<ESeverity>(4),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(50), static_cast<ETraceTag>(144) },
								"Entity Rejection (Start)",
								"Entity is being rejected due to the parent either being invalid or not yet in the RL. ParentId[$$]",
								STraceScope::GetTraceId(),
								parentId);

							for (SOrphanRejectionInfo& rejectionInfo : it->second)
							{
								if (rejectionInfo.m_pOrphanRepEnt.IsValid())
								{
									CRY_ASSERT(rejectionInfo.m_pOrphanRepEnt->IsOrphanRoot());
									rejectionInfo.m_pOrphanRepEnt->ResetIsOrphanRoot();
									RejectEntity(rejectionInfo.m_pOrphanRepEnt, rejectionInfo.m_inventoryId);
								}
							}

							m_orphanedEntitiesByMissingParentId.erase(it);
						}
					});
			}

			emplaceResult.first->second.emplace_back(pRepEnt, inventoryId);
			--numExternalRoots;
			std::swap(entitiesToCreateInOut[index], entitiesToCreateInOut[numExternalRoots]);
			continue;
		}

		pRepEnt->SetParent(pParentRepEnt, false);
		if (!ValidateAndFixParentAttachments(pRepEnt))
		{
			invalidEntitiesInOut.push_back(pRepEnt);
			--numExternalRoots;
			std::swap(entitiesToCreateInOut[index], entitiesToCreateInOut[numExternalRoots]);
			continue;
		}

		bool hasOrphanAncestor = false;
		for (CigPODWeakPtr<CReplicatedEntity> pAncestor = pParentRepEnt; pAncestor.IsValid(); pAncestor = pAncestor->GetParent())
		{
			if (pAncestor->IsOrphanRoot())
			{
				hasOrphanAncestor = true;
				break;
			}
		}

		if (hasOrphanAncestor)
		{
			--numExternalRoots;
			std::swap(entitiesToCreateInOut[index], entitiesToCreateInOut[numExternalRoots]);
		}
		else
		{
			++index;
		}
	}

	return numExternalRoots;
}

void CReplicationModel::Create(eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& entities, const SInventoryId& inventoryId)
{
	CIG_PROFILE_SCOPE("CReplicationModel::Create");

	if (entities.empty())
	{
		return;
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(28) },
			"Create Entities",
			"adding $$ entities to replication model",
			STraceScope::GetTraceId(),
			static_cast<unsigned long>(entities.size()));
	}

	using TMap = cig::phmap_adapter::flat_hash_map<EntityId, CigPODWeakPtr<CReplicatedEntity>, cig::hash<EntityId>, cig::equal_to<EntityId>, TempAllocator<std::pair<const EntityId, CigPODWeakPtr<CReplicatedEntity>>>>;
	TMap replicatedEntities;
	replicatedEntities.reserve(entities.size());

	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> invalidEntities;
	bool hasInvalidOrDuplicate = false;

	for (CigPODWeakPtr<CReplicatedEntity>& pRepEnt : entities)
	{
		if (!pRepEnt.IsValid())
		{
			hasInvalidOrDuplicate = true;
			continue;
		}

		if (pRepEnt->GetEntityId() == EntityId(0))
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
				"Replicated Entity Invalid Id",
				"Cannot have a Replicated Entity with an invalid id: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC(),
				pRepEnt->GetParentAttachId(),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", pRepEnt->GetFlags() },
				pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
			invalidEntities.push_back(pRepEnt);
			continue;
		}

		std::pair<TMap::iterator, bool> emplaceResult = replicatedEntities.try_emplace(pRepEnt->GetEntityId(), pRepEnt);
		if (emplaceResult.second)
		{
			if (ReportMalformedOCs(pRepEnt) || !ValidateAndFixEntityFlags(pRepEnt))
			{
				invalidEntities.push_back(pRepEnt);
			}
			else if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
			{
				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
					"Create Entity - Adding entity",
					"Replicated Entity: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
					STraceScope::GetTraceId(),
					pRepEnt->GetEntityId(),
					pRepEnt->GetEntityClassName(),
					pRepEnt->GetEntityClassCRC(),
					pRepEnt->GetParentAttachId(),
					cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", pRepEnt->GetFlags() },
					pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
			}
		}
		else
		{
			if (emplaceResult.first->second == pRepEnt)
			{
				pRepEnt.Reset();
				hasInvalidOrDuplicate = true;
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49), static_cast<ETraceTag>(28) },
					"Duplicate Entity In Create Batch",
					"The same entity id occurred more than once in a create batch: entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
					STraceScope::GetTraceId(),
					pRepEnt->GetEntityId(),
					pRepEnt->GetEntityClassName(),
					pRepEnt->GetEntityClassCRC(),
					pRepEnt->GetParentAttachId(),
					cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", pRepEnt->GetFlags() },
					pRepEnt->GetParent().IsValid() ? pRepEnt->GetParent()->GetEntityId() : pRepEnt->GetParentId());
				if (pRepEnt.IsValid())
				{
					delete pRepEnt.get();
				}
				hasInvalidOrDuplicate = true;
			}
		}
	}

	if (hasInvalidOrDuplicate)
	{
		entities.erase(
			std::remove_if(
				entities.begin(),
				entities.end(),
				[](const CigPODWeakPtr<CReplicatedEntity>& pRepEnt)
				{
					return !pRepEnt.IsValid();
				}),
			entities.end());

		if (entities.empty())
		{
			return;
		}
	}

	size_t numExternalRoots = 0;
	for (CigPODWeakPtr<CReplicatedEntity>& pRepEnt : entities)
	{
		TMap::iterator it = replicatedEntities.find(pRepEnt->GetParentId());
		if (it == replicatedEntities.end())
		{
			std::swap(pRepEnt, entities[numExternalRoots++]);
		}
		else
		{
			CigPODWeakPtr<CReplicatedEntity> pParentRepEnt = it->second;
			CRY_ASSERT(pParentRepEnt.IsValid());
			pRepEnt->SetParent(pParentRepEnt, true);
			if (!ValidateAndFixParentAttachments(pRepEnt))
			{
				invalidEntities.push_back(pRepEnt);
			}
		}
	}
	CRY_ASSERT(numExternalRoots > 0);

	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>> insertSpan(
		reinterpret_cast<CigPODWeakPtr<const CReplicatedEntity>*>(entities.data()),
		entities.size());
	std::vector<CEntityPtrsByEntityId<CigPODWeakPtr<const CReplicatedEntity>, 16>::SBatchInsertFailure, TempAllocator<CEntityPtrsByEntityId<CigPODWeakPtr<const CReplicatedEntity>, 16>::SBatchInsertFailure>> failures = m_replicatedEntityPtrsByEntityId.BatchInsert(insertSpan);

	if (!failures.empty())
	{
		for (const CEntityPtrsByEntityId<CigPODWeakPtr<const CReplicatedEntity>, 16>::SBatchInsertFailure& failure : failures)
		{
			if (failure.m_pTriedToInsert.IsValid())
			{
				if (failure.m_pTriedToInsert == failure.m_pDuplicate)
				{
					CRY_ASSERT_MESSAGE(false, "Failed due to inserting an entity that has already been inserted");
					entities[failure.m_index].Reset();
				}
				else
				{
					CRY_ASSERT_MESSAGE(failure.m_pDuplicate.IsValid(), "Unable to insert entity but no duplicate reported");
					if (failure.m_pTriedToInsert.IsValid())
					{
						delete CigPODWeakPtr<CReplicatedEntity>::ConstCast(failure.m_pTriedToInsert).get();
					}
				}
			}
		}

		entities.erase(
			std::remove_if(
				entities.begin(),
				entities.end(),
				[](const CigPODWeakPtr<CReplicatedEntity>& pRepEnt)
				{
					return !pRepEnt.IsValid();
				}),
			entities.end());

		if (!entities.empty())
		{
			numExternalRoots = 0;
			for (CigPODWeakPtr<CReplicatedEntity>& pRepEnt : entities)
			{
				if (!pRepEnt->GetParent().IsValid())
				{
					std::swap(pRepEnt, entities[numExternalRoots++]);
				}
			}
			CRY_ASSERT(numExternalRoots > 0);
		}
	}

	if (!entities.empty())
	{
		RehookOrphanEntities(eastl::span<CigPODWeakPtr<CReplicatedEntity>>(entities.data(), entities.size()), invalidEntities);

		if (!invalidEntities.empty())
		{
			for (CigPODWeakPtr<CReplicatedEntity>& pInvalidRepEnt : invalidEntities)
			{
				if (pInvalidRepEnt.IsValid())
				{
					CRY_ASSERT(pInvalidRepEnt->GetReplicationRoot().IsValid());
					pInvalidRepEnt = pInvalidRepEnt->GetReplicationRoot();
				}
			}

			for (CigPODWeakPtr<CReplicatedEntity>& pInvalidRepEnt : invalidEntities)
			{
				if (pInvalidRepEnt.IsValid())
				{
					RejectEntity(pInvalidRepEnt, inventoryId);
				}
			}
			invalidEntities.clear();

			entities.erase(
				std::remove_if(
					entities.begin(),
					entities.end(),
					[](const CigPODWeakPtr<CReplicatedEntity>& pRepEnt)
					{
						return !pRepEnt.IsValid() || pRepEnt->IsRemoving();
					}),
				entities.end());
		}

		if (!entities.empty())
		{
			const size_t remainingExternalRoots = ProcessEntitiesWithExternalRoots(inventoryId, numExternalRoots, entities, invalidEntities);

			if (!invalidEntities.empty())
			{
				for (CigPODWeakPtr<CReplicatedEntity>& pInvalidRepEnt : invalidEntities)
				{
					if (pInvalidRepEnt.IsValid())
					{
						CRY_ASSERT(pInvalidRepEnt->GetReplicationRoot().IsValid());
						pInvalidRepEnt = pInvalidRepEnt->GetReplicationRoot();
					}
				}

				for (CigPODWeakPtr<CReplicatedEntity>& pInvalidRepEnt : invalidEntities)
				{
					if (pInvalidRepEnt.IsValid())
					{
						RejectEntity(pInvalidRepEnt, inventoryId);
					}
				}
				invalidEntities.clear();

				entities.erase(
					std::remove_if(
						entities.begin(),
						entities.end(),
						[](const CigPODWeakPtr<CReplicatedEntity>& pRepEnt)
						{
							return !pRepEnt.IsValid() || pRepEnt->IsRemoving();
						}),
					entities.end());
			}

			for (size_t index = 0; index < remainingExternalRoots; ++index)
			{
				CigPODWeakPtr<CReplicatedEntity> pRepEnt = entities[index];
				if (pRepEnt.IsValid())
				{
					RegisterEntityHierarchy(pRepEnt, invalidEntities);
				}
			}

			if (!invalidEntities.empty())
			{
				for (CigPODWeakPtr<CReplicatedEntity>& pInvalidRepEnt : invalidEntities)
				{
					if (pInvalidRepEnt.IsValid())
					{
						CRY_ASSERT(pInvalidRepEnt->GetReplicationRoot().IsValid());
						pInvalidRepEnt = pInvalidRepEnt->GetReplicationRoot();
					}
				}

				for (CigPODWeakPtr<CReplicatedEntity>& pInvalidRepEnt : invalidEntities)
				{
					if (pInvalidRepEnt.IsValid())
					{
						RejectEntity(pInvalidRepEnt, inventoryId);
					}
				}
				invalidEntities.clear();

				entities.erase(
					std::remove_if(
						entities.begin(),
						entities.end(),
						[](const CigPODWeakPtr<CReplicatedEntity>& pRepEnt)
						{
							return !pRepEnt.IsValid() || pRepEnt->IsRemoving();
						}),
					entities.end());
			}

			CIG_PROFILE_TAG("EntityCount: ", static_cast<int>(entities.size()));
		}
	}
}

EHostType CReplicationModel::GetLocalHostType() const
{
	if (gEnv->bDedicated)
	{
		const SEngineConfigServerMesh& serverMeshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();
		if (gEnv->bIsService || serverMeshConfig.connect_to_hybrid.m_value == 0)
		{
			return EHostType::Replicant;
		}
		return EHostType::GameServer;
	}

	if (gEnv->bServer && gEnv->bClient)
	{
		return EHostType::Replicant;
	}

	return EHostType::GameClient;
}

void CReplicationModel::RecvBuryRequest(EntityId entityId)
{
	DoBury(entityId, CigPODWeakPtr<CReplicatedEntity>::ConstCast(GetReplicatedEntity(entityId)));
}

void CReplicationModel::DoBury(EntityId entityId, CigPODWeakPtr<CReplicatedEntity> pRootRepEnt)
{
	CIG_PROFILE_SCOPE("CReplicationModel::DoBury");

	if (ValidateBuryRequest(pRootRepEnt))
	{
		SStowBuryDestroyListContext stowBuryContext = DestroyReplicatedEntityHierarchy(pRootRepEnt, false);
		if (stowBuryContext.m_size != 0)
		{
			m_stowBuryQueue.Enqueue([this, stowBuryContext]()
			{
				CIG_PROFILE_SCOPE("CReplicationModel::DoBury::<lambda_1>::operator ()");

				CCigBitSet<1024> mandatoryBinds;
				if (m_pEntityGraphView != nullptr)
				{
					mandatoryBinds.Set(m_pEntityGraphView->GetConnectionId().GetIndex());
				}
				CCigBitSet<1024> noBinds;

				eastl::span<CigPODWeakPtr<CReplicatedEntity>> destroyEntities(&m_replicatedEntityDestroyList[stowBuryContext.m_index], stowBuryContext.m_size);
				for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : destroyEntities)
				{
					if (pRepEnt->IsIndependentlyStreamable())
					{
						ApplyToViews(pRepEnt->GetBoundViews(), 12, [pRepEnt](std::shared_ptr<IReplicationView> pView)
						{
							pView->UnbindIndependentlyStreamable(pRepEnt);
						});
					}
					else
					{
						CRY_ASSERT((pRepEnt->GetBoundViews() == mandatoryBinds) || (pRepEnt->GetBoundViews() == noBinds));
					}

					pRepEnt->MaskBoundViews(noBinds);
				}

				if (m_pEntityGraphView != nullptr)
				{
					m_pEntityGraphView->Bury(stowBuryContext.pRootRepEnt, ConstCastReplicatedEntityWeakPtr(destroyEntities));
				}
			});
		}
	}
}

void CReplicationModel::RecvStowRequest(EntityId entityId, SStowRequest&& stowRequest)
{
	STraceAutoScope traceScope(stowRequest.traceId);
	DoStow(GetNonConstReplicatedEntity(entityId), std::move(stowRequest), entityId);
}

void CReplicationModel::DoStow(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, SStowRequest&& stowRequest, EntityId entityId)
{
	CIG_PROFILE_SCOPE("CReplicationModel::DoStow");

	CRY_ASSERT(gEnv->IsEditor() || (GetLocalHostType() == EHostType::Replicant));

	if (stowRequest.shardId.empty())
	{
		const bool validToStow = ValidateStowRequest(pRootRepEnt);

		if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(34) },
				"Stow Entities",
				"Root entityId=$$, name=\"$$\"",
				STraceScope::GetTraceId(),
				pRootRepEnt.IsValid() ? pRootRepEnt->GetEntityId() : EntityId(),
				pRootRepEnt.IsValid() ? pRootRepEnt->GetName() : "<null pointer>");
		}

		if (validToStow)
		{
			SStowBuryDestroyListContext stowBuryContext = DestroyReplicatedEntityHierarchy(pRootRepEnt, true);
			if (stowBuryContext.m_size != 0)
			{
				m_stowBuryQueue.Enqueue([this, stowBuryContext, stowRequest = std::move(stowRequest)]()
				{
					CIG_PROFILE_SCOPE("CReplicationModel::DoStow::<lambda_1>::operator ()");

					CCigBitSet<1024> mandatoryBinds;
					if (m_pEntityGraphView != nullptr)
					{
						mandatoryBinds.Set(m_pEntityGraphView->GetConnectionId().GetIndex());
					}
					CCigBitSet<1024> noBinds;

					eastl::span<CigPODWeakPtr<CReplicatedEntity>> destroyEntities(&m_replicatedEntityDestroyList[stowBuryContext.m_index], stowBuryContext.m_size);
					for (CigPODWeakPtr<CReplicatedEntity> pRepEnt : destroyEntities)
					{
						if (pRepEnt->IsIndependentlyStreamable())
						{
							ApplyToViews(pRepEnt->GetBoundViews(), 12, [pRepEnt](std::shared_ptr<IReplicationView> pView)
							{
								pView->UnbindIndependentlyStreamable(pRepEnt);
							});
						}
						else
						{
							CRY_ASSERT((pRepEnt->GetBoundViews() == mandatoryBinds) || (pRepEnt->GetBoundViews() == noBinds));
						}

						pRepEnt->MaskBoundViews(noBinds);
					}

					if (m_pEntityGraphView != nullptr)
					{
						m_pEntityGraphView->Stow(stowBuryContext.pRootRepEnt, ConstCastReplicatedEntityWeakPtr(destroyEntities), stowRequest);
					}
				});
			}
			else if (m_pEntityGraphView != nullptr)
			{
				m_pEntityGraphView->StowFailed(entityId, stowRequest, "Stow target found but will not result in any entities being stowed");
			}
		}
		else if (m_pEntityGraphView != nullptr)
		{
			m_pEntityGraphView->StowFailed(entityId, stowRequest, "Target entity of stow request could not be found or is not valid to stow. Please check the logs for more information.");
		}
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(34) },
			"Cross Shard Stow",
			"Cross shard stow issued to shard $$ for entity $$. Stow $$ progress",
			STraceScope::GetTraceId(),
			stowRequest.shardId,
			entityId,
			CNetCVars::Get().net_disable_cross_shard_stow == 0 ? "will" : "will not");

		if (m_pEntityGraphView != nullptr && CNetCVars::Get().net_disable_cross_shard_stow == 0)
		{
			m_pEntityGraphView->Stow(entityId, eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(), stowRequest);
		}
	}
}

void CReplicationModel::DoMultiStow(const eastl::span<SStowRequest>& stowRequests)
{
	CIG_PROFILE_SCOPE("CReplicationModel::DoMultiStow");

	if (!stowRequests.empty())
	{
		struct SSortItem
		{
			CigPODWeakPtr<CReplicatedEntity> m_pRepEnt;
			SStowRequest* m_pRequest;
			uint16_t m_depth;
		};

		std::vector<SSortItem, TempAllocator<SSortItem>> sortItems;
		sortItems.reserve(stowRequests.size());

		for (SStowRequest& stowRequest : stowRequests)
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt = GetNonConstReplicatedEntity(stowRequest.entityId);
			if (pRepEnt.IsValid())
			{
				uint16_t depth = 0;
				CigPODWeakPtr<CReplicatedEntity> pCurEnt = pRepEnt;
				while (true)
				{
					pCurEnt = pCurEnt->GetParent();
					if (!pCurEnt.IsValid())
					{
						break;
					}
					++depth;
				}
				sortItems.emplace_back(SSortItem{ pRepEnt, &stowRequest, depth });
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(34) },
					"No Entity To Stow (MultiStow)",
					"Cannot Stow Entity because it isn't in the Replication Layer entityId:$$",
					STraceScope::GetTraceId(),
					stowRequest.entityId);
			}
		}

		if (stowRequests.size() > 1)
		{
			std::sort(sortItems.begin(), sortItems.end(), [](const SSortItem& lhs, const SSortItem& rhs)
			{
				return lhs.m_depth > rhs.m_depth;
			});
		}

		for (const SSortItem& item : sortItems)
		{
			DoStow(item.m_pRepEnt, std::move(*item.m_pRequest), item.m_pRepEnt->GetEntityId());
		}
	}
}

bool CReplicationModel::ValidateStowRequest(CigPODWeakPtr<CReplicatedEntity> pRepEnt) const
{
	if (!pRepEnt.IsValid())
	{
		return false;
	}

	if (pRepEnt->CanBeBuriedOrStowed())
	{
		return true;
	}

	CigPODWeakPtr<CReplicatedEntity> pParentRepEntity = pRepEnt->GetParent();

	cigTrace(
		static_cast<ESeverity>(3),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(166) },
		"Invalid Entity Stow Request (Model)",
		"Attempting to stow an entity that is either an unstreamable, object-container-spawned or not a replication-root. entityId:[$$] className:[$$] classCRC:[$$] flags:[$$] isStreamingGroupRoot:[$$] unstreamable:[$$] object-container-spawned:[$$] replication-root:[$$]  parentEntityId:[$$] parentClass:[$$] parentFlags:[$$]",
		STraceScope::GetTraceId(),
		pRepEnt->GetEntityId(),
		pRepEnt->GetEntityClassName(),
		pRepEnt->GetEntityClassCRC(),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", static_cast<unsigned int>(pRepEnt->GetFlags()) },
		pRepEnt->IsStreamingRoot(),
		pRepEnt->IsUnstreamable(),
		pRepEnt->CheckFlagsAny(static_cast<EEntityFlags>(0x800)),
		pRepEnt->CheckFlagsAny(static_cast<EEntityFlags>(0x1000)),
		pParentRepEntity.IsValid() ? pParentRepEntity->GetEntityId() : EntityId(),
		pParentRepEntity.IsValid() ? pParentRepEntity->GetEntityClassName() : "UNKNOWN",
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "ParentFlags", pParentRepEntity.IsValid() ? static_cast<unsigned int>(pParentRepEntity->GetFlags()) : 0u });

	return false;
}

bool CReplicationModel::ValidateBuryRequest(CigPODWeakPtr<CReplicatedEntity> pRepEnt) const
{
	if (!pRepEnt.IsValid())
	{
		return false;
	}

	if (!gEnv->IsEditing() && pRepEnt->IsPlayer())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(34) },
			"Bury Player",
			"Ignoring attempt to bury a player entityId=$$, name=\"$$\"",
			STraceScope::GetTraceId(),
			pRepEnt.IsValid() ? pRepEnt->GetEntityId() : EntityId(),
			pRepEnt.IsValid() ? pRepEnt->GetName() : "<null pointer>");

		return false;
	}

	if (!gEnv->IsEditing() && !pRepEnt->CanBeBuriedOrStowed())
	{
		CigPODWeakPtr<CReplicatedEntity> pParentRepEntity = pRepEnt->GetParent();

		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(34) },
			"Invalid Entity Bury Request (Model)",
			"Attempting to bury an entity that is either an unstreamable, object-container-spawned or not a replication-root. entityId:[$$] className:[$$] classCRC:[$$] flags:[$$] isStreamingGroupRoot:[$$] unstreamable:[$$] object-container-spawned:[$$] replication-root:[$$] parentEntityId:[$$] parentClass:[$$] parentFlags:[$$]",
			STraceScope::GetTraceId(),
			pRepEnt->GetEntityId(),
			pRepEnt->GetEntityClassName(),
			pRepEnt->GetEntityClassCRC(),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "Flags", static_cast<unsigned int>(pRepEnt->GetFlags()) },
			pRepEnt->IsStreamingRoot(),
			pRepEnt->IsUnstreamable(),
			pRepEnt->CheckFlagsAny(static_cast<EEntityFlags>(0x800)),
			pRepEnt->CheckFlagsAny(static_cast<EEntityFlags>(0x1000)),
			pParentRepEntity.IsValid() ? pParentRepEntity->GetEntityId() : EntityId(),
			pParentRepEntity.IsValid() ? pParentRepEntity->GetEntityClassName() : "UNKNOWN",
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>{ "ParentFlags", pParentRepEntity.IsValid() ? static_cast<unsigned int>(pParentRepEntity->GetFlags()) : 0u });

		return false;
	}

	return true;
}

JobManager::EBatchID CReplicationModel::ReadReplicatedEntityChangesFromGame()
{
	CIG_PROFILE_SCOPE("CReplicationModel::ReadReplicatedEntityChangesFromGame");

	m_fromGameDirtyEntitiesBackBuffer.Reset(800000);

	{
		CryAutoWriteLock<CIGRWLock, false> lock(m_fromGameDirtyEntitiesRWLock, true, __FUNCSIG__, true, "");
		CRY_ASSERT(m_fromGameDirtyEntitiesBackBuffer.Empty());
		std::swap(m_fromGameDirtyEntities, m_fromGameDirtyEntitiesBackBuffer);
	}

	SBatchJob<CigPODWeakPtr<CReplicatedEntity>> job(PROFILE_NETWORK, static_cast<EBatchJobAccess>(EBatchJobAccess::SerializedVariable_NetworkThreadConsume | EBatchJobAccess::GlobalFrameVariables_AllowAccess), "ReadReplicatedEntityChangesFromGame");
	job.arrDependOnJobs = gEnv->pEntitySystem->FetchSerializedVariableAsyncWriteJobs();
	job.internal_set_preFunctor([this](const SWorkerThreadContext&) -> eastl::span<CigPODWeakPtr<CReplicatedEntity>>
	{
		return eastl::span<CigPODWeakPtr<CReplicatedEntity>>(m_fromGameDirtyEntitiesBackBuffer.Data(), m_fromGameDirtyEntitiesBackBuffer.Size());
	});
	job.internal_set_functor([this](CigPODWeakPtr<CReplicatedEntity> pRepEnt, const SWorkerThreadContext& rWorkerContext)
	{
		if (!pRepEnt.IsValid())
		{
			return;
		}

		if (!pRepEnt->GetNetworkComponent())
		{
			return;
		}

		const EntityId prevParentId = pRepEnt->GetParentId();
		const std::shared_ptr<IReplicationView> pAuthoritativeHost = pRepEnt->GetAuthoritativeHost().lock();
		const bool isAuthoritative = (pAuthoritativeHost != nullptr) && (pAuthoritativeHost->GetConnectionId() == SConnectionId::LocalGameConnectionId());

		CCigDynamicBitSet<64>& fromGameDirtyVariables = m_workerDirtyVariables[rWorkerContext.workerId];
		const uint16_t dirtyFlags = m_pGameContextProxy->UpdateReplicatedEntity(pRepEnt, isAuthoritative, fromGameDirtyVariables);
		if ((dirtyFlags & 0xD3) != 0 || gEnv->IsEditing())
		{
			pRepEnt->UpdateStarHash(m_pStarHashService);
		}

		UpdateReplicatedEntityPropertiesBitsProfiling(pRepEnt, dirtyFlags);

		if (((dirtyFlags & 0x10) != 0 && prevParentId != pRepEnt->GetParentId()) || ((dirtyFlags & 0x40) != 0 && !pRepEnt->IsStreamingRoot()))
		{
			if (!pRepEnt->CheckModifiersAny(0x200) && pRepEnt->GetForceStreamedInRefCount() == 0)
			{
				if ((m_contextFlags & 2) != 0 || (m_contextFlags & 1) != 0)
				{
					const CigPODWeakPtr<CReplicatedEntity> pParentRepEnt = pRepEnt->GetParent();
					if (pRepEnt->GetBoundViews() != pParentRepEnt->GetBoundViews())
					{
						QueuePotentialViewBindChange(pRepEnt);
					}
				}
			}
		}

		if (dirtyFlags != 0)
		{
			pRepEnt->CacheDirtyStateFromGame(SConnectionId::LocalGameConnectionId(), dirtyFlags, fromGameDirtyVariables);
			QueueToNetworkDirtyEntity(pRepEnt, dirtyFlags);
		}
	});
	job.internal_set_postFunctor([this]()
	{
		PostReplicatedEntityPropertiesBitsProfiling();
	});

	return gEnv->pJobManager->QueueBatchJob(job);
}

void CReplicationModel::UpdateReplicatedEntityPropertiesBitsProfiling(CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity, uint16_t dirtyFlags)
{
	const size_t workerIndex = static_cast<size_t>(gEnv->pJobManager->GetCurrentBatchWorkerId());
	CRY_ASSERT(workerIndex < gEnv->pJobManager->GetWorkerThreadCount());

	SReplicatedEntityPropertiesBitsProfiling& profiling = m_replicatedEntityPropertiesBitsProfiling[workerIndex];

	if ((dirtyFlags & 0x1) != 0)
	{
		profiling.m_flags += 32;
	}
	if ((dirtyFlags & 0x2) != 0)
	{
		profiling.m_pos += 192;
	}
	if ((dirtyFlags & 0x4) != 0)
	{
		profiling.m_orientation += 256;
	}
	if ((dirtyFlags & 0x8) != 0)
	{
		profiling.m_scale += 64;
	}
	if ((dirtyFlags & 0x40) != 0)
	{
		profiling.m_bIsStreamingGroupRoot += 8;
	}
	if ((dirtyFlags & 0x80) != 0)
	{
		profiling.m_streamingGroupRadius += 64;
	}
	if ((dirtyFlags & 0x10) != 0)
	{
		profiling.m_parentId += 64;
		profiling.m_parentAttachId += 32;
	}
	if ((dirtyFlags & 0x20) != 0)
	{
		profiling.m_replicatedTags += 32 * static_cast<unsigned int>(pReplicatedEntity->GetReplicatedTags().size());
	}
	if ((dirtyFlags & 0x800) != 0)
	{
		const CSerializedEntityLayout& layout = pReplicatedEntity->GetLayout();
		const CCigDynamicBitSet<64>& dirtyToNetworkList = layout.GetDirtyToNetworkList();
		uint32_t variableId = dirtyToNetworkList.FindFirstSet(0);
		const uint32_t endVariableId = dirtyToNetworkList.size();
		while (variableId != endVariableId)
		{
			profiling.m_variables += 8 * layout.GetVariable(static_cast<uint16_t>(variableId)).m_size;
			variableId = dirtyToNetworkList.FindFirstSet(variableId + 1);
		}
	}
}

void CReplicationModel::PostReplicatedEntityPropertiesBitsProfiling()
{
	const float profilingPeriod = CNetCVars::Get().net_analytics_replicated_entity_properties_interval;
	if (profilingPeriod > 0.0f)
	{
		const CTimeValue currentTime = gEnv->pTimer->GetAsyncTime();
		if (!(currentTime < m_replicatedEntityPropertiesBitsProfilingNextAnalyticsPost))
		{
			const CTimeValue period(profilingPeriod);
			const CTimeValue elapsedTime = (currentTime - m_replicatedEntityPropertiesBitsProfilingNextAnalyticsPost) + period;
			m_replicatedEntityPropertiesBitsProfilingNextAnalyticsPost = currentTime + period;

			const char* const propertyNames[10] = {
				"flags",
				"pos",
				"orientation",
				"scale",
				"grouproot",
				"radius",
				"parent",
				"attachId",
				"tags",
				"variables"
			};

			unsigned int totals[10] = {};
			for (SReplicatedEntityPropertiesBitsProfiling& profiling : m_replicatedEntityPropertiesBitsProfiling)
			{
				totals[0] += profiling.m_flags;
				totals[1] += profiling.m_pos;
				totals[2] += profiling.m_orientation;
				totals[3] += profiling.m_scale;
				totals[4] += profiling.m_bIsStreamingGroupRoot;
				totals[5] += profiling.m_streamingGroupRadius;
				totals[6] += profiling.m_parentId;
				totals[7] += profiling.m_parentAttachId;
				totals[8] += profiling.m_replicatedTags;
				totals[9] += profiling.m_variables;
				profiling = SReplicatedEntityPropertiesBitsProfiling{};
			}

			const float elapsedSeconds = static_cast<float>(elapsedTime.GetSecondsAsDouble());
			for (size_t i = 0; i < 10; ++i)
			{
				if (totals[i] != 0)
				{
					const float bitsPerSecond = static_cast<float>(totals[i]) / elapsedSeconds;
					IAnalytics* const pAnalytics = gEnv->pAnalytics;
					Analytics::SAnalyticsData analyticsData;
					analyticsData.Add("property", propertyNames[i]);
					analyticsData.Add("bits", bitsPerSecond);
					pAnalytics->Event(__FUNCSIG__, "Net.ReplicatedEntity.Properties.Write", &analyticsData);
				}
			}
		}
	}
}

void CReplicationModel::QueuePotentialViewBindChange(CigPODWeakPtr<CReplicatedEntity> pRepEnt)
{
	if (pRepEnt.IsValid())
	{
		if (!pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::HasPotentialViewBindChange))
		{
			pRepEnt->AddModifiers(EReplicatedEntityModifiers::HasPotentialViewBindChange);
			m_potentialViewBindChanges.PushBack(pRepEnt);
		}
	}
}

void CReplicationModel::ProcessPotentialViewBindChanges()
{
	const size_t numChanges = m_potentialViewBindChanges.Size();
	if (numChanges == 0)
	{
		return;
	}

	const CigFixedSizeFunction<32, 0, void(size_t, size_t)> processBatch = [this](size_t startIndex, size_t endIndex) -> void
	{
		CIG_PROFILE_SCOPE("ProcessPotentialViewBindChanges");
		for (size_t index = startIndex; index < endIndex; ++index)
		{
			const CigPODWeakPtr<CReplicatedEntity> pRepEnt = m_potentialViewBindChanges[index];
			if (pRepEnt.IsValid())
			{
				CRY_ASSERT(pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::HasPotentialViewBindChange));
				pRepEnt->RemoveModifiers(EReplicatedEntityModifiers::HasPotentialViewBindChange);

				const CigPODWeakPtr<CReplicatedEntity> pParent = pRepEnt->GetParent();
				if (pParent.IsValid())
				{
					if (pRepEnt->GetBoundViews() != pParent->GetBoundViews())
					{
						if (pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::StreamingRoot))
						{
							const CCigBitSet<1024> desiredViewBinds = pRepEnt->GetBoundViews() & pParent->GetBoundViews();
							QueueViewBindChange(pRepEnt, desiredViewBinds);
						}
						else
						{
							QueueViewBindChange(pRepEnt, pParent->GetBoundViews());
						}
					}
				}
			}
		}
	};

	gEnv->pJobManager->ParallelFor(0, numChanges, processBatch);
	m_potentialViewBindChanges.Reset();
}

void CReplicationModel::ProcessStarHashResult(CigPODWeakPtr<CReplicatedEntity> pRepEnt, bool isStreamedIn, const CCigBitSet<1024>& boundViewsBitSet)
{
	CCigBitSet<1024> desiredViewsBitSet = boundViewsBitSet;
	if (isStreamedIn)
	{
		uint32_t viewIndex = boundViewsBitSet.FindFirstSet(0);
		while (viewIndex < 1024)
		{
			desiredViewsBitSet.Set(m_authorityMappingArray[viewIndex]);
			viewIndex = boundViewsBitSet.FindFirstSet(viewIndex + 1);
		}

		if (m_pTerritoryManagerLegacy != nullptr)
		{
			const unsigned int territoryConnectionIndex = m_pTerritoryManagerLegacy->GetTerritoryServerConnectionIndexForEntity(pRepEnt);
			if (territoryConnectionIndex != static_cast<unsigned int>(-1))
			{
				desiredViewsBitSet.Set(territoryConnectionIndex);
			}
		}
		else if (m_pDGSAssignmentManager != nullptr)
		{
			m_pDGSAssignmentManager->ProcessStarHashResult(m_subscriptionsForServersBitSet, pRepEnt, desiredViewsBitSet);
		}
	}

	CCigBitSet<1024> entityGraphViews;
	if (m_pEntityGraphView != nullptr)
	{
		entityGraphViews.Set(m_pEntityGraphView->GetConnectionId().GetIndex());
	}
	desiredViewsBitSet |= entityGraphViews;

	if (desiredViewsBitSet != pRepEnt->GetBoundViews())
	{
		QueueViewBindChange(pRepEnt, desiredViewsBitSet);
	}
}

void CReplicationModel::QueueViewBindChange(CigPODWeakPtr<CReplicatedEntity> pRepEnt, const CCigBitSet<1024>& viewBindBitSet)
{
	if (pRepEnt.IsValid())
	{
		CRY_ASSERT_MESSAGE(
			!m_pEntityGraphView || viewBindBitSet.Test(m_pEntityGraphView->GetConnectionId().GetIndex()) || !pRepEnt->GetBoundViews().Test(m_pEntityGraphView->GetConnectionId().GetIndex()),
			"Replicated entity is being streaming-unbound from EntityGraph view. entityId=%llu classCRC=%u parentId=%llu",
			pRepEnt->GetEntityId(),
			pRepEnt->GetEntityClassCRC(),
			pRepEnt->GetParentId());

		const CCigBitSet<1024> finalViewBinds = ForceAlwaysStreamedInEntities(pRepEnt, viewBindBitSet);
		m_viewBindChangesFront.PushBack(SQueuedViewBindChange{ pRepEnt, finalViewBinds });
	}
}

bool CReplicationModel::HasConnectionIdReadyForStreaming(const SConnectionId& connectionId) const
{
	const SSubscription* const pSubscription = GetSubscriptionByConnectionId(connectionId);
	if (pSubscription != nullptr)
	{
		return (pSubscription->events & 8) != 0;
	}
	return false;
}

void CReplicationModel::BeginDGSAssignmentPhase()
{
	if (m_pDGSManager != nullptr)
	{
		m_pDGSManager->AssertPhase(CDGSManager::EPhase::Maintenance);
		m_pDGSManager->SetPhase(CDGSManager::EPhase::Assignment);
	}
}

void CReplicationModel::EndDGSAssignmentPhase()
{
	if (m_pDGSManager != nullptr)
	{
		m_pDGSManager->AssertPhase(CDGSManager::EPhase::Assignment);
		m_pDGSManager->SetPhase(CDGSManager::EPhase::Maintenance);
	}
}

eastl::fixed_vector<std::weak_ptr<IReplicationView>, 2, true, eastl::allocator> CReplicationModel::GetInterestedServerViewsForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity)
{
	eastl::fixed_vector<std::weak_ptr<IReplicationView>, 2, true, eastl::allocator> interestedViews;

	if (m_pDGSAssignmentManager != nullptr)
	{
		std::weak_ptr<IReplicationView> pGoverningViewWeak;
		if (m_pDGSAssignmentManager->m_pTerritoryManager != nullptr)
		{
			const uint16_t territoryIndex = m_pDGSAssignmentManager->m_pTerritoryManager->FindTerritoryOfEntity(pReplicatedEntity);
			pGoverningViewWeak = m_pDGSAssignmentManager->m_pTerritoryManager->GetGoverningViewOfTerritory(territoryIndex);
		}

		const std::shared_ptr<IReplicationView> pGoverningView = pGoverningViewWeak.lock();
		if (pGoverningView != nullptr)
		{
			interestedViews.push_back(pGoverningView);
		}

		const std::shared_ptr<IReplicationView> pAuthoritativeView = pReplicatedEntity->GetAuthoritativeHost().lock();
		if (pAuthoritativeView != nullptr && pAuthoritativeView != pGoverningView)
		{
			interestedViews.push_back(pAuthoritativeView);
		}

		return interestedViews;
	}

	if (m_pTerritoryManagerLegacy != nullptr)
	{
		std::weak_ptr<IReplicationView> pTerritoryViewWeak;
		if ((pReplicatedEntity->GetFlags() & 0x200) == 0)
		{
			pTerritoryViewWeak = m_pTerritoryManagerLegacy->GetTerritoryServerViewForEntity(pReplicatedEntity);
		}
		else
		{
			CigPODWeakPtr<const CReplicatedEntity> pEntity = pReplicatedEntity;
			if (pEntity.IsValid())
			{
				if ((pEntity->GetFlags() & 0x200) != 0)
				{
					pEntity = pEntity->GetAuthorityRoot();
					if (pEntity.IsValid())
					{
						while (pEntity->GetTerritoryIndex() == 0xFFFF)
						{
							const CigPODWeakPtr<const CReplicatedEntity> pParent = pEntity->GetParent();
							if (pParent.IsValid())
							{
								pEntity = pParent->GetAuthorityRoot();
							}
							else
							{
								pEntity = CigPODWeakPtr<const CReplicatedEntity>();
							}
							if (!pEntity.IsValid())
							{
								pTerritoryViewWeak.reset();
								break;
							}
						}
						if (pEntity.IsValid())
						{
							pTerritoryViewWeak = m_pTerritoryManagerLegacy->GetOrAssignTerritoryServerView(pEntity->GetEntityId());
						}
					}
				}
				else
				{
					CRY_ASSERT_MESSAGE(false, "Entity is not a player");
				}
			}
		}

		const std::shared_ptr<IReplicationView> pTerritoryView = pTerritoryViewWeak.lock();
		if (pTerritoryView != nullptr)
		{
			interestedViews.push_back(pTerritoryView);
		}

		const std::shared_ptr<IReplicationView> pAuthoritativeView = pReplicatedEntity->GetAuthoritativeHost().lock();
		if (pAuthoritativeView != nullptr && pAuthoritativeView != pTerritoryView)
		{
			interestedViews.push_back(pAuthoritativeView);
		}

		return interestedViews;
	}

	for (const SSubscription& subscription : m_subscriptionsArray)
	{
		const std::shared_ptr<IReplicationView> pView = subscription.pListener;
		if (pView != nullptr && pView->GetRemoteHostType() == EHostType::GameServer)
		{
			interestedViews.push_back(pView);
		}
	}

	return interestedViews;
}

CCigBitSet<1024> CReplicationModel::GetInterestedServerConnectionsForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity, EContextViewState minState)
{
	const eastl::fixed_vector<std::weak_ptr<IReplicationView>, 2, true, eastl::allocator> interestedViews = GetInterestedServerViewsForEntity(pReplicatedEntity);
	CCigBitSet<1024> connections;

	for (const std::weak_ptr<IReplicationView>& pViewWeak : interestedViews)
	{
		const std::shared_ptr<IReplicationView> pView = pViewWeak.lock();
		if (pView != nullptr && pView->IsLocalStateAtOrBeyond(minState))
		{
			connections.Set(pView->GetConnectionId().GetIndex());
		}
	}

	return connections;
}

void CReplicationModel::ProcessQueuedViewBindChanges()
{
	CIG_PROFILE_FUNCTION();

	const size_t numChanges = m_viewBindChangesFront.Size();
	if (numChanges == 0)
	{
		return;
	}

	for (size_t i = 0; i < numChanges; ++i)
	{
		const SQueuedViewBindChange& change = m_viewBindChangesFront[i];
		if (change.m_pReplicatedEntity.IsValid())
		{
			const CCigBitSet<1024> unbindBitSet = change.m_pReplicatedEntity->GetBoundViews() & ~change.m_desiredViewBinds;
			StreamingUnbindFromViews(change.m_pReplicatedEntity, unbindBitSet);
		}
	}

	for (size_t i = 0; i < numChanges; ++i)
	{
		const SQueuedViewBindChange& change = m_viewBindChangesFront[i];
		if (change.m_pReplicatedEntity.IsValid())
		{
			const CigPODWeakPtr<CReplicatedEntity> pParent = change.m_pReplicatedEntity->GetParent();
			if (pParent.IsValid() && (change.m_desiredViewBinds & ~pParent->GetBoundViews()).Any())
			{
				if (m_pStarHashService != nullptr)
				{
					if (!change.m_pReplicatedEntity->CheckModifiersAny(EReplicatedEntityModifiers::StreamingRoot))
					{
						const bool gameViewDesired = change.m_desiredViewBinds.Test(0);
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
							"View Bind Deferred",
							"View bind for entity that is not a streaming group root requeued. EntityId[$$] ClassCRC[$$] ParentId[$$] ParentName[$$] GameViewDesired[$$]",
							change.m_pReplicatedEntity->GetEntityId(),
							change.m_pReplicatedEntity->GetEntityClassCRC(),
							pParent->GetEntityId(),
							pParent->GetName(),
							gameViewDesired);

						m_viewBindChangesBack.PushBack(SQueuedViewBindChange{ change.m_pReplicatedEntity, pParent->GetBoundViews() });
					}
				}
				else
				{
					m_viewBindChangesBack.PushBack(change);
				}
			}
			else
			{
				const CCigBitSet<1024> bindBitSet = change.m_desiredViewBinds & ~change.m_pReplicatedEntity->GetBoundViews();
				StreamingBindToViews(change.m_pReplicatedEntity, bindBitSet);
			}
		}
	}

	m_viewBindChangesFront.m_storage.Reset(100000 * sizeof(SQueuedViewBindChange));
	std::swap(m_viewBindChangesFront, m_viewBindChangesBack);
}

void CReplicationModel::QueueToNetworkDirtyEntity(CigPODWeakPtr<CReplicatedEntity> pRepEnt, uint16_t dirtyFlags)
{
	if (pRepEnt.IsValid() && dirtyFlags != 0)
	{
		if (pRepEnt->AddToNetworkDirtyFlags(dirtyFlags) == 0)
		{
			m_toNetworkDirtyEntities.PushBack(pRepEnt);
		}
	}
}

void CReplicationModel::ProcessToNetworkDirtyEntities()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	bool hasDirtyViews = false;
	ApplyToViews(
		m_subscriptionsBitSet,
		EReplicationViewEvent::eRVE_ViewSync,
		[&hasDirtyViews](IReplicationView* pView)
		{
			hasDirtyViews = true;
		});

	if (hasDirtyViews)
	{
		const size_t numDirtyEntities = m_toNetworkDirtyEntities.Size();
		CIG_PROFILE_TAG("entities: ", numDirtyEntities);

		CNetwork::s_pThis->m_scheduler.QueueParallelFor(
			CNetScheduler::ESchedulerPhase::ViewSyncEntities,
			numDirtyEntities,
			[this](size_t startIndex, size_t endIndex)
			{
				CIG_PROFILE_SCOPE("ProcessToNetworkDirtyEntities");
				CIG_PROFILE_TAG("entities: ", endIndex - startIndex);

				for (size_t i = startIndex; i < endIndex; ++i)
				{
					CigPODWeakPtr<CReplicatedEntity> pRepEnt = m_toNetworkDirtyEntities[i];
					if (pRepEnt.IsValid())
					{
						const uint16_t dirtyFlags = pRepEnt->GetToNetworkDirtyFlags();
						CRY_ASSERT(dirtyFlags != TEntityNetworkDirtyFlags(0));
						pRepEnt->ClearToNetworkDirtyFlags();

						if (pRepEnt.IsValid())
						{
							ApplyToViews(
								pRepEnt->GetBoundViews(),
								EReplicationViewEvent::eRVE_ViewSync,
								[pRepEnt, dirtyFlags](IReplicationView* pView)
								{
									pView->RequestViewSyncForEntity(pRepEnt, dirtyFlags);
								});
						}

						pRepEnt->ClearToNetworkDirtyVariables();
						pRepEnt->ClearModifier(EReplicatedEntityModifiers::LayoutChanged);
					}
				}
			});

		CNetwork::s_pThis->m_scheduler.BlockingRunPhase(CNetScheduler::ESchedulerPhase::ViewSyncEntities);
		m_toNetworkDirtyEntities.Reset(100000);
	}
}

void CReplicationModel::WriteReplicatedEntityChangesToGame()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	struct SSerializedComponentCallbacksContext
	{
		INetworkComponentPtr_NoSpawnChecks m_pNetworkComponent;
		uint16_t m_dirtyFlags;
	};

	static CIGThreadSafeObjectContainer<SSerializedComponentCallbacksContext> s_needsCallback(500000000);

	SBatchJob<CigPODWeakPtr<CReplicatedEntity>> receiveDirtyValuesJob(
		PROFILE_NETWORK,
		EBatchJobAccess::SerializedVariable_NetworkThreadConsume,
		"ReceiveDirtyValues");

	receiveDirtyValuesJob.arrDependOnJobs = gEnv->pEntitySystem->FetchSerializedVariableAsyncWriteJobs();

	receiveDirtyValuesJob.SetPreFunctor(
		[this](const SWorkerThreadContext& workerContext) -> eastl::span<CigPODWeakPtr<CReplicatedEntity>>
		{
			CRY_ASSERT(m_toGameDirtyEntitiesBackBuffer.Empty());
			std::swap(m_toGameDirtyEntities, m_toGameDirtyEntitiesBackBuffer);
			const size_t numDirtyEntities = m_toGameDirtyEntitiesBackBuffer.Size();
			CIG_PROFILE_TAG("Dirty entities: ", numDirtyEntities);
			s_needsCallback.Reset(50000);
			return eastl::span<CigPODWeakPtr<CReplicatedEntity>>(m_toGameDirtyEntitiesBackBuffer.Data(), numDirtyEntities);
		});

	receiveDirtyValuesJob.SetFunctor(
		[this](CigPODWeakPtr<CReplicatedEntity> pRepEnt, const SWorkerThreadContext& workerContext)
		{
			if (pRepEnt.IsValid())
			{
				INetworkComponentPtr_NoSpawnChecks pNetworkComponent = pRepEnt->GetNetworkComponent();
				CRY_ASSERT(pNetworkComponent);
				if (!pNetworkComponent || !pNetworkComponent->GetEntity())
				{
					CRY_ASSERT(pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::ToGameDirty));
					if (pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::ToGameDirty))
					{
						m_toGameDirtyEntities.PushBack(pRepEnt);
					}
					return;
				}

				CRY_ASSERT(pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::ToGameDirty));
				pRepEnt->ClearModifier(EReplicatedEntityModifiers::ToGameDirty);

				const uint16_t dirtyFlags = pRepEnt->GetToGameDirtyFlags();
				const bool isFlush = pRepEnt->CheckModifiersAny(EReplicatedEntityModifiers::FlushToGame);
				if (isFlush)
				{
					pRepEnt->ClearModifier(EReplicatedEntityModifiers::FlushToGame);
				}

				const SNetEntityPropertiesView propertiesView =
				{
					pRepEnt->GetFlags(),
					pRepEnt->IsStreamingRoot(),
					&pRepEnt->GetStreamingGroupRadius(),
					&pRepEnt->GetReplicatedTags(),
					&pRepEnt->GetOwnership(),
					&pRepEnt->GetTransform(),
					pRepEnt->GetParentId(),
					pRepEnt->GetParentAttachId(),
				};

				if (pNetworkComponent->ReceiveDirtyValuesFromNetwork(pRepEnt->GetEntityId(), dirtyFlags, &propertiesView, &pRepEnt->GetLayout(), isFlush))
				{
					s_needsCallback.PushBack(SSerializedComponentCallbacksContext{ pNetworkComponent, dirtyFlags });
				}

				if ((dirtyFlags & 0x800) != 0)
				{
					pRepEnt->ClearToGameDirtyVariables();
				}

				pRepEnt->ClearToGameDirtyFlags();
			}
		});

	receiveDirtyValuesJob.SetPostFunctor(
		[this]()
		{
			m_toGameDirtyEntitiesBackBuffer.Reset();
		});

	const JobManager::EBatchID receiveJobId = gEnv->pJobManager->QueueBatchJob(&receiveDirtyValuesJob);

	SBatchJob<SSerializedComponentCallbacksContext> callbacksJob(
		PROFILE_NETWORK,
		static_cast<EBatchJobAccess>(EBatchJobAccess::SerializedVariable_AllowAccess | EBatchJobAccess::GlobalFrameVariables_AllowAccess),
		"PerformCallbacks");

	callbacksJob.arrDependOnJobs.push_back(receiveJobId);

	callbacksJob.SetPreFunctor(
		[](const SWorkerThreadContext& workerContext) -> eastl::span<SSerializedComponentCallbacksContext>
		{
			const size_t numCallbacks = s_needsCallback.Size();
			CIG_PROFILE_TAG("Callbacks: ", numCallbacks);
			return eastl::span<SSerializedComponentCallbacksContext>(s_needsCallback.Data(), numCallbacks);
		});

	callbacksJob.SetFunctor(
		[](SSerializedComponentCallbacksContext& context, const SWorkerThreadContext& workerContext)
		{
			context.m_pNetworkComponent->PostNetworkReceivePerformCallbacks(context.m_dirtyFlags);
		});

	const JobManager::EBatchID callbacksJobId = gEnv->pJobManager->QueueBatchJob(&callbacksJob);
	gEnv->pJobManager->SyncBatchJobs(callbacksJobId);
}

CryStringT<char> CReplicationModel::GetConnectionsAsString(const CCigBitSet<1024>& connections) const
{
	CryStringT<char> result;
	for (int i = connections.FindFirstSet(0); i < connections.Size(); i = connections.FindFirstSet(i + 1))
	{
		if (m_subscriptionsArray[i].pListener != nullptr)
		{
			const SConnectionId connectionId = m_subscriptionsArray[i].pListener->GetConnectionId();
			result += CryStringT<char>().Format("{%u, %u} ", connectionId.GetIndex(), connectionId.GetSalt());
		}
		else
		{
			result += CryStringT<char>().Format("{%u, unknown} ", static_cast<unsigned int>(i));
		}
	}
	return result;
}

void CReplicationModel::SetupTerritories()
{
	if (m_pTerritoryManager != nullptr)
	{
		m_pTerritoryManager->SetupTerritories(m_pRootReplicatedEntity);
	}

	if (m_pTerritoryManagerLegacy != nullptr)
	{
		m_pTerritoryManagerLegacy->SetupTerritories(-1, false);
	}
}

CCigBitSet<1024> CReplicationModel::ForceAlwaysStreamedInEntities(CigPODWeakPtr<CReplicatedEntity> pRepEnt, const CCigBitSet<1024>& targetViews)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if ((pRepEnt->CheckFlagsAny(ENTITY_FLAG_EDITOR_UNREMOVABLE)
		|| pRepEnt->IsForceStreamedIn()
		|| pRepEnt->GetForceStreamedInRefCount() != 0)
		&& !pRepEnt->IsRemoving())
	{
		CCigBitSet<1024> forcedViews;
		if (gEnv->bIsService)
		{
			std::weak_ptr<IReplicationView> pTerritoryViewWeak;
			if (m_pTerritoryManagerLegacy != nullptr)
			{
				pTerritoryViewWeak = m_pTerritoryManagerLegacy->GetTerritoryServerViewForEntity(pRepEnt);
			}
			else if (m_pDGSAssignmentManager != nullptr)
			{
				CTerritoryManager* pTerritoryManager = m_pDGSAssignmentManager->GetTerritoryManager();
				if (pTerritoryManager != nullptr)
				{
					const uint16_t territoryIndex = pTerritoryManager->FindTerritoryOfEntity(pRepEnt);
					pTerritoryViewWeak = pTerritoryManager->GetGoverningViewOfTerritory(territoryIndex);
				}
			}

			if (std::shared_ptr<IReplicationView> pTerritoryView = pTerritoryViewWeak.lock())
			{
				if (pTerritoryView->IsLocalStateAtOrBeyond(eCVS_ReadyToStream))
				{
					forcedViews.Set(pTerritoryView->GetConnectionId().GetIndex());
				}

				if (std::shared_ptr<IReplicationView> pAuthoritativeHost = pRepEnt->GetAuthoritativeHost())
				{
					if (pAuthoritativeHost != pTerritoryView && pAuthoritativeHost->IsLocalStateAtOrBeyond(eCVS_ReadyToStream))
					{
						forcedViews.Set(pAuthoritativeHost->GetConnectionId().GetIndex());
					}
				}
			}
		}
		else
		{
			if (HasConnectionIdReadyForStreaming(SConnectionId::LocalGameConnectionId()))
			{
				forcedViews.Set(SConnectionId::LocalGameConnectionId().GetIndex());
			}

			if (m_pEditorView != nullptr)
			{
				forcedViews.Set(m_pEditorView->GetConnectionId().GetIndex());
			}
		}

		return targetViews | forcedViews;
	}

	return targetViews;
}

void CReplicationModel::ProcessForceStreamedInEntities()
{
	if (m_pGameContextProxy != nullptr)
	{
		m_pGameContextProxy->ProcessForceStreamedInEntities(
			[this](CigPODWeakPtr<CReplicatedEntity> pRepEnt, bool forceStreamIn)
			{
				UpdateForceStreamedInEntityHierarchy(pRepEnt, forceStreamIn);
			});
	}
}

bool CReplicationModel::IsFullyStreamedOut(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt) const
{
	CCigBitSet<1024> expectedBoundViews;
	if (m_pEntityGraphView != nullptr)
	{
		expectedBoundViews.Set(m_pEntityGraphView->GetConnectionId().GetIndex());
	}

	return pConstRepEnt->GetBoundViews() == expectedBoundViews;
}

ISelectiveOCStreamingManager* CReplicationModel::GetISelectiveOCStreamingManager()
{
	return m_pSelectiveOCStreamingManager;
}

void CReplicationModel::SetForceStreamIn(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, bool forceStreamIn)
{
	if (pConstRepEnt.IsValid())
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
		pRepEnt->ForceStreamInEntity(this, pRepEnt->GetParent(), forceStreamIn);
	}
	else
	{
		cigTrace(
			ESeverity::Warning,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::EntityStreaming },
			"Force Stream In (Missing Entity)",
			"Tried to set/unset force stream in on an entity that does not exist");
	}
}

void CReplicationModel::UpdateForceStreamedInEntityHierarchy(CigPODWeakPtr<CReplicatedEntity> pRepEnt, bool forceStreamIn)
{
	CRY_ASSERT(IsBindCullingEnabled() || IsStreamingEnabled());

	if (forceStreamIn)
	{
		pRepEnt->ForEachReplicationRootAncestor(
			[this](CigPODWeakPtr<CReplicatedEntity> pCurrentRepEnt) -> bool
			{
				if (pCurrentRepEnt->CheckFlagsAny(ENTITY_FLAG_NOT_STREAMABLE))
				{
					return false;
				}

				if (pCurrentRepEnt->IncrementForceStreamedInRefCount() == 1)
				{
					if (pCurrentRepEnt->IsStreamingRoot())
					{
						QueueViewBindChange(pCurrentRepEnt, CCigBitSet<1024>());
						pCurrentRepEnt->DestroyStarHash(m_pStarHashService);
					}
					else
					{
						QueuePotentialViewBindChange(pCurrentRepEnt);
					}
				}

				return true;
			});
	}
	else
	{
		pRepEnt->ForEachReplicationRootAncestor(
			[this](CigPODWeakPtr<CReplicatedEntity> pCurrentRepEnt) -> bool
			{
				if (pCurrentRepEnt->CheckFlagsAny(ENTITY_FLAG_NOT_STREAMABLE))
				{
					return false;
				}

				CRY_ASSERT(pCurrentRepEnt->GetForceStreamedInRefCount() >= uint32_t(1));
				if (pCurrentRepEnt->DecrementForceStreamedInRefCount() != 0)
				{
					return false;
				}

				if (!pCurrentRepEnt->IsRemoving())
				{
					if (pCurrentRepEnt->IsStarHashable())
					{
						pCurrentRepEnt->UpdateStarHash(m_pStarHashService);
					}
					else if (pCurrentRepEnt->IsForceStreamedOut())
					{
						QueueViewBindChange(pCurrentRepEnt, m_subscriptionsForAllBatchesBitSet);
					}
					else
					{
						QueuePotentialViewBindChange(pCurrentRepEnt);
					}
				}

				return true;
			});
	}
}

void CReplicationModel::SetForceStreamOut(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, bool forceStreamOut)
{
	if (!pConstRepEnt.IsValid())
	{
		cigTrace(
			ESeverity::Warning,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::EntityStreaming },
			"Force Stream Out (Missing Entity)",
			"Tried to set/unset force stream out on an entity that does not exist");
		return;
	}

	if (!IsBindCullingEnabled() && !IsStreamingEnabled())
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(165) },
			"Force Stream Out (Streaming Disabled)",
			"Tried to set/unset force stream out on an entity in a game mode where streaming is disabled");
		return;
	}

	if (!pConstRepEnt->IsReplicationRoot())
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(165) },
			"Force Stream Out (Not Replication Root)",
			"Was asked to set/unset force stream out on an entity that is not a replication root id=$$ name=\"$$\"",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pConstRepEnt->GetEntityId()),
			cigTraceFld_text<cigTraceFldDef_Name>(pConstRepEnt->GetName()));
		return;
	}

	if (pConstRepEnt->IsForceStreamedIn())
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(165) },
			"Force Stream Out (Streaming State Conflict)",
			"Was asked to set/unset force stream out on an entity that is force streamed in id=$$ name=\"$$\"",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pConstRepEnt->GetEntityId()),
			cigTraceFld_text<cigTraceFldDef_Name>(pConstRepEnt->GetName()));
		return;
	}

	if (pConstRepEnt->IsForceStreamedOut() != forceStreamOut)
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt = const_pointer_cast<CReplicatedEntity>(pConstRepEnt);
		if (forceStreamOut)
		{
			pRepEnt->SetFlags(ENTITY_FLAG_FORCE_STREAM_OUT);
			if (!pRepEnt->IsForceStreamedIn() && pRepEnt->GetForceStreamedInRefCount() == 0)
			{
				QueueViewBindChange(pRepEnt, m_subscriptionsForAllBatchesBitSet);
				pRepEnt->DestroyStarHash(m_pStarHashService);
			}
		}
		else
		{
			if (gEnv->bEditor)
			{
				CryGUID guid;
				if (gEnv->pGame->GetGameToEditorInterface()->ResolveEntityGUIDQuery(pRepEnt->GetEntityId(), &guid))
				{
					pRepEnt->SetFlags(ENTITY_FLAG_EDITOR_UNREMOVABLE);
				}
			}

			pRepEnt->ClearFlags(ENTITY_FLAG_FORCE_STREAM_OUT);
			if (m_pStarHashService != nullptr && pRepEnt->IsStarHashable())
			{
				pRepEnt->UpdateStarHash(m_pStarHashService);
			}
			else
			{
				QueuePotentialViewBindChange(pRepEnt);
			}
		}
	}
}

void CReplicationModel::ReleasePlayerFromShard(EntityId playerId, SDisconnectionInfo&& disconnection, std::vector<SStowRequest>&& stowRequests)
{
	switch (GetLocalHostType())
	{
	case EHostType::Replicant:
	{
		RecvReleasePlayerFromShard(playerId, std::move(disconnection), stowRequests);
		break;
	}
	case EHostType::GameServer:
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(40) },
			"Requesting Release Player From Shard",
			"playerId:$$ disconnectionCause:$$ stowCount:$$",
			STraceScope::GetTraceId(),
			playerId,
			disconnection.m_cause,
			stowRequests.size());

		m_stowBuryQueue.Enqueue([this, playerId, disconnection = std::move(disconnection), stowRequests = std::move(stowRequests)]()
		{
			ApplyToViews(m_subscriptionsBitSet, 1, [playerId, disconnection, stowRequests](std::shared_ptr<IReplicationView> pView)
			{
				pView->SendReleasePlayerFromShard(playerId, disconnection, stowRequests);
			});
		});
		break;
	}
	default:
	{
		CRY_ASSERT_MESSAGE(false, "Can only be called from replicant or game server");
		break;
	}
	}
}

void CReplicationModel::RecvReleasePlayerFromShard(EntityId playerId, SDisconnectionInfo&& disconnection, const eastl::span<SStowRequest>& stowRequests)
{
	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(40) },
		"Releasing Player From Shard",
		"playerId:$$ stowCount:$$",
		STraceScope::GetTraceId(),
		playerId,
		stowRequests.size());

	DoMultiStow(stowRequests);
	AsyncDisconnectPlayer(playerId, std::move(disconnection));
}

void CReplicationModel::AsyncDisconnectPlayer(EntityId playerId, SDisconnectionInfo&& disconnection)
{
	m_stowBuryQueue.Enqueue([this, playerId, disconnection = std::move(disconnection)]() mutable
	{
		DoAsyncDisconnectPlayer(playerId, std::move(disconnection));
	});
}

void CReplicationModel::DoAsyncDisconnectPlayer(EntityId playerId, SDisconnectionInfo&& disconnection)
{
	CRY_ASSERT_MESSAGE(GetLocalHostType() == EHostType::Replicant, "Can only be called on Replicants");

	const SSubscription* pSubscription = GetSubscriptionByPlayerEntityId(playerId);
	if (pSubscription != nullptr && pSubscription->pListener != nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(40) },
			"Disconnecting Client",
			"playerId:$$ disconnectionCause:$$",
			STraceScope::GetTraceId(),
			playerId,
			disconnection.m_cause);

		std::shared_ptr<IReplicationView> pView = pSubscription->pListener;
		pView->Disconnect(std::move(disconnection));
	}
}

void CReplicationModel::RecvLoadBalancingScore(std::shared_ptr<IReplicationView> pSourceView, float loadBalancingScore)
{
	if (m_pDGSManager != nullptr)
	{
		const SConnectionId connectionId = pSourceView->GetConnectionId();
		CRY_ASSERT(m_pDGSManager->m_phase == CDGSManager::EPhase::Maintenance);
		const uint16_t index = m_pDGSManager->GetIndexForConnection(connectionId.GetIndex());
		if (index != 0xFFFF)
		{
			m_pDGSManager->UpdateConfirmedScore(index, loadBalancingScore);
		}
	}
}
