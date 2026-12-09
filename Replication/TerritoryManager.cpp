#include "StdAfx.h"
#include "TerritoryManager.h"

#include <cstring>
#include <utility>
#include <vector>

#include <CryCore/Assert/CigAssert.h>
#include <CryNetwork/IUniverseHierarchyService.h>
#include <CrySystem/ICIGServices.h>
#include <CrySystem/IConfigService.h>
#include <CrySystem/IEtcdConfigAdmin.h>
#include <CrySystem/IJobManager.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Pak/ICryPak.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CryThreading/CryThread.h>
#include <jansson.h>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/IReplicationView.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"
#include "Utils/FunctorQueue.h"

STerritoryManagerConfig::STerritoryManagerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "territories", "Territory Manager settings")
	, default_config_file(this, "default_config_file", "star-services/territories/sta1-pyr1-nyx2.json")
	, seed_configuration(this, "seed_configuration", true)
	, fallback_territory_mode(this, "fallback_territory_mode", 0)
	, enable_territory_usage_tracking(this, "enable_territory_usage_tracking", false)
	, server_meshing_mode(this, "server_meshing_mode", 0)
{
}

StartupConfig::SAutoRegisterConfig<STerritoryManagerConfig> g_AutoRegConfigSTerritoryManagerConfig;

namespace
{
	struct SuperGUIDResolvedContext
	{
		eastl::vector<size_t> m_superGuidIndexes;
		eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsResponse> m_resolvedSuperGuids;
	};
}

CTerritoryManager::STerritory::STerritory(STerritory&& other) noexcept
{
	CRY_ASSERT(other.m_governingViewLock.m_eWriteLockOwner == LockOwner::NO_OWNER);
	m_pGoverningView = std::move(other.m_pGoverningView);
	m_name = std::move(other.m_name);
	m_roots = std::move(other.m_roots);
	m_territoryIndex = other.m_territoryIndex;
	m_isInUse = other.m_isInUse;
}

CTerritoryManager::STerritory& CTerritoryManager::STerritory::operator=(STerritory&& other) noexcept
{
	if (this != &other)
	{
		CRY_ASSERT(m_governingViewLock.m_eWriteLockOwner == LockOwner::NO_OWNER);
		CRY_ASSERT(other.m_governingViewLock.m_eWriteLockOwner == LockOwner::NO_OWNER);
		m_pGoverningView = std::move(other.m_pGoverningView);
		m_name = std::move(other.m_name);
		m_roots = std::move(other.m_roots);
		m_territoryIndex = other.m_territoryIndex;
		m_isInUse = other.m_isInUse;
	}
	return *this;
}

CTerritoryManager::CTerritoryManager(CReplicationModel* pModel, CFunctorQueue& modelFunctorQueue, CigFixedSizeFunction<8, 0, void(unsigned int)>&& onTerritoriesSetupFinished)
	: m_config(&gEnv->pStartupConfig->GetConfig<STerritoryManagerConfig>())
	, m_configListenerId(0)
	, m_processingConfigReload(false)
	, m_pModel(pModel)
	, m_modelFunctorQueue(&modelFunctorQueue)
	, m_onTerritoriesSetupFinished(std::move(onTerritoriesSetupFinished))
	, m_meshingMode(static_cast<EMeshingMode>(m_config->server_meshing_mode.m_value))
	, m_territoryMode(ETerritoryMode::ConfigurationFile)
{
	if (m_config->server_meshing_mode.m_value != 0)
	{
		CRY_ASSERT_MESSAGE(false, "QDSM and Fully Dynamic Meshing are currently partially implemented. Only use these modes when testing in Development builds. Changing the mode requires a Process restart.");
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"New TerritoryManager Enabled",
		"Initializing the new territory manager in territory mode $$ server meshing mode $$",
		cigTraceFld_int<cigTraceFldDef_Int>("territoryMode", static_cast<int>(m_territoryMode)),
		cigTraceFld_int<cigTraceFldDef_Int>("serverMeshingMode", static_cast<int>(m_meshingMode)));
}

CTerritoryManager::~CTerritoryManager()
{
	if (m_configListenerId != 0)
	{
		ICIGServicesExternal* pExternalServices = gEnv->pCIGServices->GetExternal();
		if (IConfigService* pConfigService = pExternalServices->GetConfigService())
		{
			pConfigService->RemoveConfigListener(m_configListenerId);
		}
	}

	m_resolveEntityGEIDsFuture.Cancel();
	m_resolveSuperGUIDsFuture.Cancel();

	if (m_resolveSuperGUIDsWorkState.m_pWorkItem != nullptr)
	{
		gEnv->pJobManager->CancelBackgroundJob(m_resolveSuperGUIDsWorkState.m_pWorkItem, m_resolveSuperGUIDsWorkState.m_nSalt, "__cdecl CTerritoryManager::~CTerritoryManager(void)");
	}

	if (m_parseTerritoryConfigStringWorkState.m_pWorkItem != nullptr)
	{
		gEnv->pJobManager->CancelBackgroundJob(m_parseTerritoryConfigStringWorkState.m_pWorkItem, m_parseTerritoryConfigStringWorkState.m_nSalt, "__cdecl CTerritoryManager::~CTerritoryManager(void)");
	}
}

uint16_t CTerritoryManager::FindTerritoryOfEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	CigPODWeakPtr<const CReplicatedEntity> pCurrRoot = pRepEnt->GetReplicationRoot();
	while (pCurrRoot.IsValid())
	{
		if (pCurrRoot->GetTerritoryIndex() != 0xFFFF)
		{
			return pCurrRoot->GetTerritoryIndex();
		}

		if (m_meshingMode == EMeshingMode::QuasiDynamic && (pCurrRoot->GetFlags() & 0x80000) != 0)
		{
			return 0xFFFF;
		}

		const CigPODWeakPtr<const CReplicatedEntity> pParent = pCurrRoot->GetParent();
		if (pParent.IsValid())
		{
			pCurrRoot = pParent->GetReplicationRoot();
		}
		else
		{
			pCurrRoot = CigPODWeakPtr<const CReplicatedEntity>();
		}
	}

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territory Not Found",
		"Territory not found in the hierarchy of entity $$",
		pRepEnt->GetEntityId());

	return 0xFFFF;
}

void CTerritoryManager::OnReplicationRootAdded(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());
	CRY_ASSERT(pRepEnt->IsReplicationRoot());

	if (m_territoryMode == ETerritoryMode::ConfigurationFile)
	{
		cig::phmap_adapter::node_hash_map<EntityId, uint16_t, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator it = m_unresolvedStreamingGroups.find(pRepEnt->GetEntityId());
		if (it != m_unresolvedStreamingGroups.end())
		{
			const uint16_t territoryIndex = it->second;
			if (territoryIndex < m_territories.size())
			{
				AddRootToTerritory(m_territories[territoryIndex], pRepEnt);
				m_unresolvedStreamingGroups.erase(it);
				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
					"Resolved Streaming Group",
					"Unresolved streaming group has been added as a territory root - entityId=$$ territoryIndex=$$",
					cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
					cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryIndex", static_cast<unsigned long>(territoryIndex)));
			}
		}
	}
	else if (IsEntityValidTerritoryRoot(pRepEnt))
	{
		STerritory& territory = CreateTerritory();
		AddRootToTerritory(territory, pRepEnt);
	}
}

void CTerritoryManager::SetTerritoryInUse(uint16_t territoryIndex)
{
	if (m_config->enable_territory_usage_tracking.m_value && territoryIndex < m_territories.size())
	{
		m_territories[territoryIndex].m_isInUse = true;
	}
}

void CTerritoryManager::ResetUnusedGoverningViews()
{
	if (!m_config->enable_territory_usage_tracking.m_value)
	{
		return;
	}

	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::GetThreadId());

	for (STerritory& territory : m_territories)
	{
		if (!territory.m_isInUse)
		{
			CryAutoWriteLock<CIGRWLock, false> lock(territory.m_governingViewLock, true, __FUNCSIG__, true, "territory.m_governingViewLock");
			if (!territory.m_pGoverningView.expired())
			{
				territory.m_pGoverningView.reset();
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
					"Territory Governing View Reset",
					"Territory #$$ name=\"$$\" has no bound replicated entities and the governing view has been reset",
					cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryIndex", static_cast<unsigned long>(territory.m_territoryIndex)),
					cigTraceFld_text<cigTraceFldDef_Text>("territoryName", territory.m_name.c_str()));
			}
		}
	}
}

std::weak_ptr<IReplicationView> CTerritoryManager::GetGoverningViewOfTerritory(uint16_t territoryIndex) const
{
	if (territoryIndex == 0xFFFF)
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (territoryIndex >= m_territories.size())
	{
		CRY_ASSERT_MESSAGE(false, "Territory index %u falls outside the allowed range [0, %llu)", static_cast<unsigned int>(territoryIndex), static_cast<unsigned long long>(m_territories.size()));
		return std::weak_ptr<IReplicationView>();
	}

	const STerritory& territory = m_territories[territoryIndex];
	const_cast<CIGRWLock&>(territory.m_governingViewLock).RLock(__FUNCSIG__, "territory.m_governingViewLock", true);
	std::weak_ptr<IReplicationView> pViewWeak = territory.m_pGoverningView;
	const_cast<CIGRWLock&>(territory.m_governingViewLock).RUnlock();
	return pViewWeak;
}

CTerritoryManager::SViewAssignmentResult CTerritoryManager::TrySetAndGetGoverningViewOfTerritory(uint16_t territoryIndex, std::weak_ptr<IReplicationView> pGoverningViewWeak)
{
	if (territoryIndex >= m_territories.size())
	{
		CRY_ASSERT_MESSAGE(false, "Territory index %u falls outside the allowed range [0, %llu)", static_cast<unsigned int>(territoryIndex), static_cast<unsigned long long>(m_territories.size()));
		return SViewAssignmentResult{ std::weak_ptr<IReplicationView>(), false };
	}

	STerritory& territory = m_territories[territoryIndex];
	std::shared_ptr<IReplicationView> pGoverningView = pGoverningViewWeak.lock();
	if (pGoverningView == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "Attempt made to assign territory #%u name=\"%s\" a null governing view, assignment has been rejected", static_cast<unsigned int>(territoryIndex), territory.m_name.c_str());
		territory.m_governingViewLock.RLock(__FUNCSIG__, "territory.m_governingViewLock", true);
		std::weak_ptr<IReplicationView> pCurrentView = territory.m_pGoverningView;
		territory.m_governingViewLock.RUnlock();
		return SViewAssignmentResult{ std::move(pCurrentView), false };
	}

	CryAutoWriteLock<CIGRWLock, false> lock(territory.m_governingViewLock, true, __FUNCSIG__, true, "territory.m_governingViewLock");
	if (!territory.m_pGoverningView.expired())
	{
		return SViewAssignmentResult{ territory.m_pGoverningView, false };
	}

	territory.m_pGoverningView = pGoverningViewWeak;

	const SConnectionId& connectionId = pGoverningView->GetConnectionId();
	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territory Assigned Governing View",
		"Territory #$$ name=\"$$\" has been assigned a governing view connection={$$, $$} processName=$$ remoteNetworkNodeId=$$",
		cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryIndex", static_cast<unsigned long>(territory.m_territoryIndex)),
		cigTraceFld_text<cigTraceFldDef_Text>("territoryName", territory.m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>("connectionId", connectionId.GetIndex()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>("connectionSalt", connectionId.GetSalt()),
		cigTraceFld_text<cigTraceFldDef_Text>("processName", pGoverningView->GetProcessName()),
		cigTraceFld_text<cigTraceFldDef_Text>("remoteNetworkNodeId", pGoverningView->GetRemoteNetworkNodeId().ToString().c_str()));

	return SViewAssignmentResult{ pGoverningViewWeak, true };
}

CTerritoryManager::SViewAssignmentResult CTerritoryManager::TrySetAndGetGoverningViewOfTerritory(uint16_t territoryIndex, CigFixedSizeFunction<8, 0, std::weak_ptr<IReplicationView>()>& getGoverningViewFn)
{
	if (territoryIndex >= m_territories.size())
	{
		CRY_ASSERT_MESSAGE(false, "Territory index %u falls outside the allowed range [0, %llu)", static_cast<unsigned int>(territoryIndex), static_cast<unsigned long long>(m_territories.size()));
		return SViewAssignmentResult{ std::weak_ptr<IReplicationView>(), false };
	}

	STerritory& territory = m_territories[territoryIndex];
	CryAutoWriteLock<CIGRWLock, false> lock(territory.m_governingViewLock, true, __FUNCSIG__, true, "territory.m_governingViewLock");
	if (!territory.m_pGoverningView.expired())
	{
		return SViewAssignmentResult{ territory.m_pGoverningView, false };
	}

	std::weak_ptr<IReplicationView> pGoverningViewWeak = getGoverningViewFn();
	std::shared_ptr<IReplicationView> pGoverningView = pGoverningViewWeak.lock();
	if (pGoverningView == nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territory Governing View Assignment Failed",
			"Attempt made to assign territory #$$ name=\"$$\" but no there is no available governing view, assignment has been rejected",
			cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryIndex", static_cast<unsigned long>(territoryIndex)),
			cigTraceFld_text<cigTraceFldDef_Text>("territoryName", territory.m_name.c_str()));
		return SViewAssignmentResult{ territory.m_pGoverningView, false };
	}

	territory.m_pGoverningView = pGoverningViewWeak;

	const SConnectionId& connectionId = pGoverningView->GetConnectionId();
	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territory Assigned Governing View",
		"Territory #$$ name=\"$$\" has been assigned a governing view connection={$$, $$} processName=$$ remoteNetworkNodeId=$$",
		cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryIndex", static_cast<unsigned long>(territory.m_territoryIndex)),
		cigTraceFld_text<cigTraceFldDef_Text>("territoryName", territory.m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>("connectionId", connectionId.GetIndex()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>("connectionSalt", connectionId.GetSalt()),
		cigTraceFld_text<cigTraceFldDef_Text>("processName", pGoverningView->GetProcessName()),
		cigTraceFld_text<cigTraceFldDef_Text>("remoteNetworkNodeId", pGoverningView->GetRemoteNetworkNodeId().ToString().c_str()));

	return SViewAssignmentResult{ pGoverningViewWeak, true };
}

void CTerritoryManager::OnReplicationViewDisconnected(std::weak_ptr<IReplicationView> pGoverningViewWeak)
{
	std::shared_ptr<IReplicationView> pDisconnectedView = pGoverningViewWeak.lock();
	if (pDisconnectedView == nullptr)
	{
		return;
	}

	for (STerritory& territory : m_territories)
	{
		CryAutoWriteLock<CIGRWLock, false> lock(territory.m_governingViewLock, true, __FUNCSIG__, true, "territory.m_governingViewLock");
		std::shared_ptr<IReplicationView> pCurrentView = territory.m_pGoverningView.lock();
		if (pCurrentView == pDisconnectedView)
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Territory Governing View Disconnected",
				"Governing view of territory #$$ name=\"$$\" has disconnected",
				cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryIndex", static_cast<unsigned long>(territory.m_territoryIndex)),
				cigTraceFld_text<cigTraceFldDef_Text>("territoryName", territory.m_name.c_str()));

			territory.m_pGoverningView.reset();
		}
	}
}

CTerritoryManager::STerritory& CTerritoryManager::CreateTerritory()
{
	STerritory& territory = m_territories.emplace_back();
	territory.m_territoryIndex = static_cast<uint16_t>(m_territories.size() - 1);
	return territory;
}

void CTerritoryManager::AddRootToTerritory(STerritory& territory, CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (pRepEnt->GetTerritoryIndex() == 0xFFFF)
	{
		territory.m_roots.push_back(pRepEnt);
		CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRepEnt)->SetTerritoryIndex(territory.m_territoryIndex);
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Failed to Assign Entity to Territory",
			"Failed to assign an entity as the root of a territory, the entity is already a territory root. There may be duplicate entries in the territories config territoryName=$$ entityId=$$",
			cigTraceFld_text<cigTraceFldDef_Text>("territoryName", territory.m_name.c_str()),
			pRepEnt->GetEntityId());
	}
}

bool CTerritoryManager::IsEntityValidTerritoryRoot(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	if (!pRepEnt->IsReplicationRoot())
	{
		return false;
	}

	if (!pRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
	{
		return false;
	}

	if (!pRepEnt->IsZoneHost())
	{
		return false;
	}

	if (pRepEnt->GetEntityClassCRC() == 1201409309u)
	{
		return true;
	}

	if (m_territoryMode == ETerritoryMode::SystemChildUnstreamableZoneHosts)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt->GetParent();
		if (pParent.IsValid() && pParent->GetEntityClassCRC() == 1201409309u)
		{
			return true;
		}
		return false;
	}

	if (m_territoryMode != ETerritoryMode::PlanetsAndMoons)
	{
		return false;
	}

	return pRepEnt->GetEntityClassCRC() == 2556207422u;
}

void CTerritoryManager::SetupTerritoriesByEntityHierarchy(CigPODWeakPtr<const CReplicatedEntity> pRootEnt)
{
	if (!pRootEnt.IsValid())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territories Setup Error No Root Entity",
			"Failed to setup territories by entity hierarchy, no root entity provided");
		return;
	}

	CRY_ASSERT(!m_processingConfigReload);

	if (m_configListenerId != 0)
	{
		ICIGServicesExternal* pExternalServices = gEnv->pCIGServices->GetExternal();
		if (IConfigService* pConfigService = pExternalServices->GetConfigService())
		{
			pConfigService->RemoveConfigListener(m_configListenerId);
		}
		m_configListenerId = 0;
	}

	ClearTerritories();

	CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRootEnt)->ForEachChildRecursive([this](CigPODWeakPtr<CReplicatedEntity> pChildEnt)
	{
		if (IsEntityValidTerritoryRoot(pChildEnt))
		{
			STerritory& territory = CreateTerritory();
			if (const char* szName = pChildEnt->GetName())
			{
				territory.m_name = szName;
			}
			AddRootToTerritory(territory, pChildEnt);
		}
		return true;
	});

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Entity Hierarchy Setup Finished",
		"Finished setting up $$ territories based on entity hierarchy traversal",
		cigTraceFld_ulong<cigTraceFldDef_Count>("numTerritories", static_cast<unsigned long>(m_territories.size())));

	if (m_onTerritoriesSetupFinished)
	{
		m_onTerritoriesSetupFinished(static_cast<unsigned int>(m_territories.size()));
	}
}

void CTerritoryManager::SetupTerritoriesByConfigurationFileStart(CigPODWeakPtr<const CReplicatedEntity> pRootEnt)
{
	if (m_processingConfigReload)
	{
		return;
	}

	m_processingConfigReload = true;

	if (m_pendingTerritories.empty() && m_pendingStreamingGroups.empty())
	{
		if (!InitializeTerritoryConfig(pRootEnt) || m_territoryMode != ETerritoryMode::ConfigurationFile)
		{
			m_processingConfigReload = false;
			return;
		}
	}

	if (m_pendingTerritories.empty())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territories Config Not Loaded",
			"Configuration was not loaded. Check the log to see all the file issues");
		m_processingConfigReload = false;
		return;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Setup",
		"Setting up $$ streaming groups in $$ territories based on current configuration",
		static_cast<unsigned long>(m_pendingStreamingGroups.size()),
		static_cast<unsigned long>(m_pendingTerritories.size()));

	ICIGServicesInternal* pInternalServices = gEnv->pCIGServices->GetInternal();
	IUniverseHierarchyService* pUniverseHierarchy = pInternalServices->GetUniverseHierarchyService();
	if (pUniverseHierarchy == nullptr)
	{
		SetupTerritoriesByConfigurationFileFinish();
		return;
	}

	eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsRequest> superGuidsRequestList;
	eastl::vector<size_t> superGuidIndexes;

	for (size_t i = 0; i < m_pendingStreamingGroups.size(); ++i)
	{
		const SStreamingGroupData& streamingGroup = m_pendingStreamingGroups[i];
		if (streamingGroup.m_entityId.IsValid())
		{
			continue;
		}

		if (streamingGroup.m_superGUID.IsValid())
		{
			IUniverseHierarchyService::SResolveSuperGUIDsRequest request{};
			request.relativeToEntityId = streamingGroup.m_superGUID.GetRelativeToEntityId();
			request.superGUID = streamingGroup.m_superGUID.GetGuids();
			request.bIncludeMetadata = false;
			superGuidsRequestList.push_back(std::move(request));
			superGuidIndexes.push_back(i);
		}
		else if (streamingGroup.m_locationId != 0)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Location IDs Not Supported",
				"Resolving of Location IDs is not available. Use SuperGUIDs instead");
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Unresolvable Territory",
				"The config did not specify any resolvable identifier");
		}
	}

	if (superGuidsRequestList.empty())
	{
		SetupTerritoriesByConfigurationFileFinish();
		return;
	}

	CFuture<CigResult<eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsResponse>, CigError>> resolveFuture =
		pUniverseHierarchy->ResolveSuperGUIDs(gEnv->GetShardId(), superGuidsRequestList, false, 120);

	m_resolveSuperGUIDsFuture = resolveFuture.OnResolved(
		[this, superGuidIndexes = std::move(superGuidIndexes), pRootEnt](CigResult<eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsResponse>, CigError>&& result) mutable
		{
			if (result)
			{
				std::shared_ptr<SuperGUIDResolvedContext> ctx = std::make_shared<SuperGUIDResolvedContext>();
				ctx->m_superGuidIndexes = std::move(superGuidIndexes);
				ctx->m_resolvedSuperGuids = std::move(result.GetSuccess());

				static JobManager::SRefillQueue s_refillQueue("RESOLVE_SUPER_GUIDS");
				gEnv->pJobManager->SubmitBackgroundJob(
					&m_resolveSuperGUIDsWorkState,
					&s_refillQueue,
					[this, ctx]()
					{
						for (size_t superGuidIndex = 0; superGuidIndex < ctx->m_resolvedSuperGuids.size(); ++superGuidIndex)
						{
							CRY_ASSERT(superGuidIndex < ctx->m_superGuidIndexes.size());
							const size_t groupIdx = ctx->m_superGuidIndexes[superGuidIndex];
							SStreamingGroupData& streamingGroup = m_pendingStreamingGroups[groupIdx];
							const IUniverseHierarchyService::SResolveSuperGUIDsResponse& resolved = ctx->m_resolvedSuperGuids[superGuidIndex];
							if (resolved.remainingSuperGUID.empty())
							{
								streamingGroup.m_entityId = resolved.entityId;
							}
							else
							{
								cigFld::ContentList guidList(10);
								guidList.AddContent("Full SuperGUID: ", 0);
								for (const CryGUID& guid : streamingGroup.m_superGUID.GetGuids())
								{
									guidList.AddContent("$$", 1, cigTraceFld_text<cigTraceFldDef_GUID>(guid.ToString().c_str()));
								}
								guidList.AddContent(". Remaining SuperGUID: ", 0);
								for (const CryGUID& guid : resolved.remainingSuperGUID)
								{
									guidList.AddContent("$$", 1, cigTraceFld_text<cigTraceFldDef_GUID>(guid.ToString().c_str()));
								}

								cigTrace(
									static_cast<ESeverity>(3),
									{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
									"Partial SuperGUID Resolution",
									"Universe Hierarchy Service failed to fully resolve \"$$\". ",
									cigTraceFld_text<cigTraceFldDef_Text>(nullptr, streamingGroup.m_name.c_str()),
									guidList);
							}
						}

						m_modelFunctorQueue->Push([this]()
						{
							SetupTerritoriesByConfigurationFileFinish();
						});
					});
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
					"SuperGUIDs Resolution Failed",
					"Universe Hierarchy Service failed to resolve the provided SuperGUIDs. Error: $$",
					result.GetError());

				m_modelFunctorQueue->Push([this, pRootEnt]()
				{
					m_pendingTerritories.clear();
					m_pendingStreamingGroups.clear();
					m_processingConfigReload = false;
					InitializeTerritoryConfigByFallbackMode(pRootEnt);
				});
			}
		});
}

void CTerritoryManager::SetupTerritoriesByConfigurationFileFinish()
{
	if (m_territoryMode != ETerritoryMode::ConfigurationFile)
	{
		m_pendingTerritories.clear();
		m_pendingStreamingGroups.clear();
		m_unresolvedStreamingGroups.clear();
		m_processingConfigReload = false;
		return;
	}

	ClearTerritories();
	m_territories.swap(m_pendingTerritories);
	m_unresolvedStreamingGroups.clear();

	for (const SStreamingGroupData& streamingGroup : m_pendingStreamingGroups)
	{
		if (!streamingGroup.m_entityId.IsValid())
		{
			cigFld::ContentList guidList(10);
			guidList.AddContent("Full SuperGUID: ", 0);
			for (const CryGUID& guid : streamingGroup.m_superGUID.GetGuids())
			{
				guidList.AddContent("$$", 1, cigTraceFld_text<cigTraceFldDef_GUID>(guid.ToString().c_str()));
			}

			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(31), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Unresolved Streaming Group",
				"Streaming Group used in territory has not been resolved to a valid entity id - name=\"$$\" superGUID:",
				cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, streamingGroup.m_name.c_str()),
				cigTraceFld_text<cigTraceFldDef_Text>("name", streamingGroup.m_name.c_str()),
				guidList);
			continue;
		}

		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(streamingGroup.m_entityId);
		if (pRepEnt.IsValid())
		{
			if (streamingGroup.m_territoryIndex < m_territories.size())
			{
				AddRootToTerritory(m_territories[streamingGroup.m_territoryIndex], pRepEnt);
			}
		}
		else
		{
			cigFld::ContentList guidList(10);
			guidList.AddContent("Full SuperGUID: ", 0);
			for (const CryGUID& guid : streamingGroup.m_superGUID.GetGuids())
			{
				guidList.AddContent("$$", 1, cigTraceFld_text<cigTraceFldDef_GUID>(guid.ToString().c_str()));
			}

			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Unresolved Streaming Group",
				"Streaming Group used in territory has no corresponding replicated entity in model - name=\"$$\" entityId=$$ superGUID:",
				cigTraceFld_text<cigTraceFldDef_Text>("name", streamingGroup.m_name.c_str()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(streamingGroup.m_entityId),
				guidList);
			m_unresolvedStreamingGroups.emplace(streamingGroup.m_entityId, streamingGroup.m_territoryIndex);
		}
	}

	m_pendingTerritories.clear();
	m_pendingStreamingGroups.clear();
	m_processingConfigReload = false;

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Config Setup Finished",
		"Finished setting up $$ territories based on current configuration",
		cigTraceFld_ulong<cigTraceFldDef_Count>("numTerritories", static_cast<unsigned long>(m_territories.size())));

	if (m_onTerritoriesSetupFinished)
	{
		m_onTerritoriesSetupFinished(static_cast<unsigned int>(m_territories.size()));
	}
}

bool CTerritoryManager::InitializeTerritoryConfig(CigPODWeakPtr<const CReplicatedEntity> pRootEnt)
{
	const EInitByConfigServiceResult serviceResult = InitializeTerritoryConfigByService();
	if (serviceResult == EInitByConfigServiceResult::Success)
	{
		return true;
	}

	CigResult<CryStringT<char>, EInitByConfigFileError> fileResult = InitializeTerritoryConfigByFile();
	if (fileResult)
	{
		if (serviceResult == EInitByConfigServiceResult::FailedConfigNotFound && m_config->seed_configuration.m_value)
		{
			UpsertConfigToConfigService(std::move(fileResult.GetSuccess()));
		}
		return true;
	}

	return InitializeTerritoryConfigByFallbackMode(pRootEnt);
}

CTerritoryManager::EInitByConfigServiceResult CTerritoryManager::InitializeTerritoryConfigByService()
{
	ICIGServicesExternal* pExternalServices = gEnv->pCIGServices->GetExternal();
	IConfigService* pConfigService = pExternalServices->GetConfigService();
	if (pConfigService == nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territories Setup Error No Config Service",
			"Config file can't be set up by config service file, config service isn't available");
		return EInitByConfigServiceResult::Failed;
	}

	bool hasParsedConfig = false;
	SPendingConfig pendingConfig;
	EInitByConfigServiceResult serviceResult = EInitByConfigServiceResult::Failed;

	CigResult<SEtcdConfig, CigError> configResult = pConfigService->GetConfig("network", "territories");
	if (configResult)
	{
		const SEtcdConfig& etcdConfig = configResult.GetSuccess();
		std::optional<SPendingConfig> parsed = ParseTerritoryConfigString(etcdConfig.value.c_str(), etcdConfig.id.c_str(), etcdConfig.version);
		if (parsed.has_value())
		{
			pendingConfig = std::move(*parsed);
			hasParsedConfig = true;
		}
	}
	else
	{
		const CigError& error = configResult.GetError();
		if (error.GetErrorCode() == grpc::StatusCode::NOT_FOUND)
		{
			serviceResult = EInitByConfigServiceResult::FailedConfigNotFound;
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Territory Config Not Found",
				"The territory config could not be initialized from config service, the config was not found error=$$",
				error.GetErrorMessage());
		}
		else
		{
			serviceResult = EInitByConfigServiceResult::Failed;
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Failed to Fetch Territory Config",
				"The territory config could not be initialized from config service, failed to retrieve config from the config service error=$$",
				error.GetErrorMessage());
		}
	}

	if (m_configListenerId == 0)
	{
		m_configListenerId = pConfigService->AddConfigListener(
			"network",
			"territories",
			true,
			[this](const SEtcdConfig& updatedConfig)
			{
				static JobManager::SRefillQueue s_refillQueue("PARSE_TERRITORY_CONFIG_STRING");
				gEnv->pJobManager->SubmitBackgroundJob(
					&m_parseTerritoryConfigStringWorkState,
					&s_refillQueue,
					[this, configPtr = &updatedConfig]()
					{
						std::optional<SPendingConfig> parsed = ParseTerritoryConfigString(
							configPtr->value.c_str(),
							configPtr->id.c_str(),
							configPtr->version);
						if (parsed.has_value())
						{
							m_modelFunctorQueue->Push([this, pending = std::move(*parsed)]() mutable
							{
								m_pendingTerritories = std::move(pending.m_pendingTerritories);
								m_pendingStreamingGroups = std::move(pending.m_pendingStreamingGroups);
								SetupTerritories(m_pModel->ExternalGetRootReplicatedEntity());
							});
						}
					});
			});
	}

	if (hasParsedConfig)
	{
		m_pendingTerritories = std::move(pendingConfig.m_pendingTerritories);
		m_pendingStreamingGroups = std::move(pendingConfig.m_pendingStreamingGroups);
		return EInitByConfigServiceResult::Success;
	}

	return serviceResult;
}

CigResult<CryStringT<char>, CTerritoryManager::EInitByConfigFileError> CTerritoryManager::InitializeTerritoryConfigByFile()
{
	const char* szFileName = m_config->default_config_file.m_value;
	FILE* pFile = gEnv->pCryPak->FOpen(szFileName, "rb", 0);
	if (pFile == nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Failed to Open Territory Config File",
			"The territory config could not be initalized from local file, failed to open the territory config file $$",
			cigTraceFld_text<cigTraceFldDef_Asset>("fileName", szFileName));
		return CigResult<CryStringT<char>, EInitByConfigFileError>(EInitByConfigFileError::FailedOpeningFile);
	}

	gEnv->pCryPak->FSeek(pFile, 0, SEEK_END);
	const size_t fileSize = gEnv->pCryPak->FTell(pFile);
	gEnv->pCryPak->FSeek(pFile, 0, SEEK_SET);

	eastl::vector<char> buffer;
	if (static_cast<int>(fileSize) > 0)
	{
		buffer.resize(static_cast<int>(fileSize) + 1);
		gEnv->pCryPak->FReadRaw(buffer.data(), 1u, fileSize, pFile, __FUNCTION__);
		buffer[fileSize] = '\0';
	}

	gEnv->pCryPak->FClose(pFile);

	const char* szData = buffer.data();
	std::optional<SPendingConfig> parsed = ParseTerritoryConfigString(szData, szFileName, -1);
	if (!parsed.has_value())
	{
		return CigResult<CryStringT<char>, EInitByConfigFileError>(EInitByConfigFileError::FailedParsingConfigString);
	}

	m_pendingTerritories = std::move(parsed->m_pendingTerritories);
	m_pendingStreamingGroups = std::move(parsed->m_pendingStreamingGroups);
	return CigResult<CryStringT<char>, EInitByConfigFileError>(CryStringT<char>(szData));
}

bool CTerritoryManager::InitializeTerritoryConfigByFallbackMode(CigPODWeakPtr<const CReplicatedEntity> pRootEnt)
{
	const int fallbackMode = m_config->fallback_territory_mode.m_value;
	if (static_cast<unsigned int>(fallbackMode - 2) > 2u)
	{
		CRY_ASSERT_MESSAGE(false, "Territory manager mode %d is not supported as a fallback mode", fallbackMode);
		return false;
	}

	m_territoryMode = static_cast<ETerritoryMode>(fallbackMode);
	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Setting up Territories in Fallback Mode",
		"Setting up territories in fallback mode $$",
		cigTraceFld_int<cigTraceFldDef_Int>("territoryMode", fallbackMode));

	m_processingConfigReload = false;
	SetupTerritoriesByEntityHierarchy(pRootEnt);
	return true;
}

void CTerritoryManager::UpsertConfigToConfigService(CryStringT<char>&& configStr)
{
	SEtcdConfig territories;
	territories.key = "network";
	territories.id = "territories";
	territories.value = std::move(configStr);
	territories.version = -1;

	SConfigParams configParams{};
	configParams.productName = gEnv->szProductName;

	ICIGServicesInternal* pInternalServices = gEnv->pCIGServices->GetInternal();
	IEtcdConfigAdmin* pConfigAdmin = pInternalServices->GetConfigServiceAdmin();
	CFuture<CigResult<SEtcdConfigVersion, CigError>> upsertFuture = pConfigAdmin->UpsertConfig(configParams, territories);

	CFutureHandle handle = upsertFuture.OnResolved(
		[&territories](CigResult<SEtcdConfigVersion, CigError>&& result)
		{
			if (result)
			{
				const SEtcdConfigVersion& ver = result.GetSuccess();
				territories.versionName = ver.versionName;
				territories.version = ver.version;
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Default Config Seeded",
					"Config '$$' (Version $$) seeded",
					cigTraceFld_text<cigTraceFldDef_Id>(nullptr, territories.id.c_str()),
					cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(territories.version).c_str()));
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(4),
					{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Default Config Seeding Failed",
					"Seeding config failed with error $$",
					result.GetError());
			}
		});

	handle.Wait(__FUNCTION__);
}

std::optional<CTerritoryManager::SPendingConfig> CTerritoryManager::ParseTerritoryConfigString(const char* data, const char* fileName, int version)
{
	json_error_t jsonError;
	json_t* pRoot = json_loads(data, 0, &jsonError);
	if (pRoot == nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
			"Territories Config Load Error",
			"Config '$$' (Version $$) failed to load! Failed to read Line: $$. Error: $$",
			cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, fileName),
			cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(version).c_str()),
			jsonError.line,
			jsonError.text);
		return std::nullopt;
	}

	eastl::vector<STerritory> pendingTerritories;
	eastl::vector<SStreamingGroupData> pendingStreamingGroups;

	json_t* pTerritoriesArray = json_object_get(pRoot, "Territories");
	if (pTerritoriesArray != nullptr)
	{
		const size_t numTerritories = json_array_size(pTerritoriesArray);
		if (numTerritories > 0)
		{
			pendingTerritories.reserve(numTerritories);
			for (size_t i = 0; i < numTerritories; ++i)
			{
				json_t* pTerritoryObj = json_array_get(pTerritoriesArray, i);
				json_t* pNameObj = json_object_get(pTerritoryObj, "Name");
				json_t* pStreamingGroupsObj = json_object_get(pTerritoryObj, "StreamingGroups");
				if (pNameObj == nullptr || pStreamingGroupsObj == nullptr)
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
						"Territories Config Attributes Error",
						"Territory #$$ is invalid (missing attributes). Skipping. Source $$",
						i,
						cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, fileName));
					continue;
				}

				STerritory territory;
				territory.m_name = json_string_value(pNameObj);
				territory.m_territoryIndex = static_cast<uint16_t>(pendingTerritories.size());
				pendingTerritories.push_back(std::move(territory));

				const size_t numStreamingGroups = json_array_size(pStreamingGroupsObj);
				for (size_t j = 0; j < numStreamingGroups; ++j)
				{
					json_t* pGroupObj = json_array_get(pStreamingGroupsObj, j);
					json_t* pGroupNameObj = json_object_get(pGroupObj, "Name");
					json_t* pLocationIdObj = json_object_get(pGroupObj, "LocationID");
					json_t* pSuperGuidObj = json_object_get(pGroupObj, "SuperGUID");
					if (pGroupNameObj != nullptr)
					{
						SStreamingGroupData groupData;
						groupData.m_territoryIndex = static_cast<uint16_t>(pendingTerritories.size() - 1);
						groupData.m_name = json_string_value(pGroupNameObj);
						if (pLocationIdObj != nullptr)
						{
							groupData.m_locationId = static_cast<uint32_t>(json_integer_value(pLocationIdObj));
						}
						if (pSuperGuidObj != nullptr)
						{
							groupData.m_superGUID.Construct(NET_ROOT_ENTITYID, json_string_value(pSuperGuidObj));
						}

						if (pLocationIdObj != nullptr || pSuperGuidObj != nullptr)
						{
							pendingStreamingGroups.push_back(std::move(groupData));
						}
						else
						{
							cigTrace(
								static_cast<ESeverity>(3),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
								"Territories Config Missing SuperGUID or LocationID",
								"Streaming group $$ requires either a super GUID or a location ID",
								groupData.m_name.c_str());
						}
					}
					else
					{
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
							"Territories Config Name Error",
							"Territory #$$ has nameless streaming group #$$. Skipping. Source: $$",
							i,
							j,
							cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, fileName));
					}
				}
			}
		}
	}

	json_decref(pRoot);

	if (pendingTerritories.empty())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
			"Territory Config Error",
			"Config '$$' (Version $$) failed to load! File did not define any territories",
			cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, fileName),
			cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(version).c_str()));
		return std::nullopt;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
		"Territory Config Loaded",
		"Config '$$' (Version $$) loaded. $$ territories and $$ streaming groups",
		cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, fileName),
		cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(version).c_str()),
		pendingTerritories.size(),
		pendingStreamingGroups.size());

	SPendingConfig result;
	result.m_pendingTerritories = std::move(pendingTerritories);
	result.m_pendingStreamingGroups = std::move(pendingStreamingGroups);
	return result;
}

void CTerritoryManager::WriteCurrentTerritoryConfigurationFile(const char* file)
{
	struct STerritoryInfo
	{
		CryStringT<char> m_name;
		eastl::vector<CigPODWeakPtr<const CReplicatedEntity>> m_roots;
	};

	ICIGServicesInternal* pInternalServices = gEnv->pCIGServices->GetInternal();
	IUniverseHierarchyService* pUniverseHierarchy = pInternalServices->GetUniverseHierarchyService();
	if (pUniverseHierarchy == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "pUniverseHierarchy");
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"IUniverseHierarchyService Not Available",
			"The IUniverseHierarchyService is not available");
		return;
	}

	eastl::vector<STerritoryInfo> territoryInfo;
	territoryInfo.reserve(m_territories.size());
	eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsRequest> resolveRequest;

	for (const STerritory& territory : m_territories)
	{
		STerritoryInfo info;
		info.m_name = territory.m_name;
		info.m_roots = territory.m_roots;
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRoot : territory.m_roots)
		{
			if (pRoot.IsValid())
			{
				IUniverseHierarchyService::SResolveEntityGEIDsRequest req;
				req.entityId = pRoot->GetEntityId();
				req.relativeToEntityId = NET_ROOT_ENTITYID;
				req.bIncludeMetadata = true;
				resolveRequest.push_back(req);
			}
		}
		territoryInfo.push_back(std::move(info));
	}

	CryStringT<char> fileName(file);
	CFuture<CigResult<eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>, CigError>> resolveFuture =
		pUniverseHierarchy->ResolveEntityGEIDs(gEnv->GetShardId(), resolveRequest, true, 120);

	m_resolveEntityGEIDsFuture = resolveFuture.OnResolved(
		[territoryInfo = std::move(territoryInfo), fileName = std::move(fileName)](CigResult<eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>, CigError>&& result)
		{
			if (!result)
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
					"EntityGEID Resolution Failed",
					"Universe Hierarchy Service failed to resolve the provided EntityIDs. Error: $$",
					result.GetError());
				return;
			}

			struct SEntityInfo
			{
				CryStringT<char> szSuperGuid;
				const IUniverseHierarchyService::SEntityMetadata* pMetadata = nullptr;
			};

			const eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>& superGuids = result.GetSuccess();
			struct SEntityInfoResolver
			{
				const eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>& superGuids;

				SEntityInfo operator()(EntityId id) const
				{
					SEntityInfo entityInfo;
					for (const IUniverseHierarchyService::SResolveEntityGEIDsResponse& entry : superGuids)
					{
						if (entry.entityId == id)
						{
							const CSuperGUID superGuid(NET_ROOT_ENTITYID, entry.superGUID);
							superGuid.Destruct(entityInfo.szSuperGuid);
							if (entry.metadata.has_value())
							{
								entityInfo.pMetadata = &entry.metadata.value();
							}
							break;
						}
					}
					return entityInfo;
				}
			};
			const SEntityInfoResolver resolveEntityInfo{ superGuids };

			json_t* pJsonRoot = json_object();
			json_t* pTerritoriesArray = json_array();
			json_object_set_new(pJsonRoot, "Territories", pTerritoriesArray);

			for (const STerritoryInfo& territory : territoryInfo)
			{
				if (territory.m_roots.empty())
				{
					continue;
				}

				json_t* pTerritoryObj = json_object();
				json_array_append_new(pTerritoriesArray, pTerritoryObj);

				json_t* pStreamingGroupsArray = json_array();
				json_object_set_new(pTerritoryObj, "Name", json_string(territory.m_name.c_str()));
				json_object_set_new(pTerritoryObj, "StreamingGroups", pStreamingGroupsArray);

				for (const CigPODWeakPtr<const CReplicatedEntity>& pRoot : territory.m_roots)
				{
					if (!pRoot.IsValid())
					{
						continue;
					}

					const EntityId entityId = pRoot->GetEntityId();
					const SEntityInfo entityInfo = resolveEntityInfo(entityId);
					if (entityInfo.szSuperGuid.empty())
					{
						const char* szEntityName = pRoot->GetName();
						if (szEntityName == nullptr)
						{
							szEntityName = "<Entity Not Spawned>";
						}
						cigTrace(
							static_cast<ESeverity>(4),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
							"Territories Config Warning",
							"Streaming Group $$ is has unresolvable EntityId $$",
							szEntityName,
							entityId);
						continue;
					}

					json_t* pGroupObj = json_object();
					json_array_append_new(pStreamingGroupsArray, pGroupObj);
					const char* szName = pRoot->GetName();
					json_object_set_new(pGroupObj, "Name", json_string(szName != nullptr ? szName : ""));
					json_object_set_new(pGroupObj, "SuperGUID", json_string(entityInfo.szSuperGuid.c_str()));

					if (entityInfo.pMetadata != nullptr)
					{
						static const char* const s_typeNames[] = { "Invalid", "Universe", "SolarSystem", "ObjectContainer", "Location", "Editor" };
						uint32_t typeIdx = static_cast<uint32_t>(entityInfo.pMetadata->type);
						if (typeIdx > 5u)
						{
							typeIdx = 5u;
						}
						json_object_set_new(pGroupObj, "Name", json_string(entityInfo.pMetadata->name.c_str()));
						json_object_set_new(pGroupObj, "OCName", json_string(entityInfo.pMetadata->ocName.c_str()));
						json_object_set_new(pGroupObj, "LocationID", json_integer(entityInfo.pMetadata->locationId));
						json_object_set_new(pGroupObj, "LocationName", json_string(entityInfo.pMetadata->locationName.c_str()));
						json_object_set_new(pGroupObj, "Type", json_integer(static_cast<json_int_t>(entityInfo.pMetadata->type)));
						json_object_set_new(pGroupObj, "TypeName", json_string(s_typeNames[typeIdx]));
						json_object_set_new(pGroupObj, "Entities", json_integer(entityInfo.pMetadata->numEntities));
						json_object_set_new(pGroupObj, "EntitiesMoveable", json_integer(entityInfo.pMetadata->numEntitiesMoveable));
						json_object_set_new(pGroupObj, "EntitiesImmovable", json_integer(entityInfo.pMetadata->numEntitiesImmovable));
					}
				}
			}

			const int dumpResult = json_dump_file(pJsonRoot, fileName.c_str(), JSON_INDENT(2));
			json_decref(pJsonRoot);

			if (dumpResult != 0)
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Config Write to File Failed",
					"Failed to write territory config file, errorCode=$$",
					cigTraceFld_int<cigTraceFldDef_Int>("errorCode", dumpResult));
			}
		});
}

void CTerritoryManager::NetDumpTerritory(const STerritory& territory) const
{
	const_cast<CIGRWLock&>(territory.m_governingViewLock).RLock(__FUNCSIG__, "territory.m_governingViewLock", true);

	CryStringT<char> governingViewStr("<unassigned>");
	if (const std::shared_ptr<IReplicationView> pGoverningView = territory.m_pGoverningView.lock())
	{
		const SConnectionId& connId = pGoverningView->GetConnectionId();
		const CryFixedStringT<37> nodeIdStr = CryGUID::Destruct(pGoverningView->GetRemoteNetworkNodeId());
		governingViewStr.Format("<connectionId={%u,%u} nodeId=%s>", connId.GetIndex(), connId.GetSalt(), nodeIdStr.c_str());
	}

	CryLogAlways("  Index: %hu", territory.m_territoryIndex);
	CryLogAlways("  Name: %s", territory.m_name.c_str());
	CryLogAlways("  Governing View: %s\n", governingViewStr.c_str());

	const_cast<CIGRWLock&>(territory.m_governingViewLock).RUnlock();
}

void CTerritoryManager::ClearTerritories()
{
	for (const STerritory& territory : m_territories)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRoot : territory.m_roots)
		{
			if (pRoot.IsValid())
			{
				CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRoot)->SetTerritoryIndex(0xFFFF);
			}
		}
	}
	m_territories.clear();
}
