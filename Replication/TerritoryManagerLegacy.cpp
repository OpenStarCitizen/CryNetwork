#include "StdAfx.h"
#include "TerritoryManagerLegacy.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <functional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <CigCommon/Function/CryFunction.h>
#include <CryCore/Assert/CigAssert.h>
#include <CryCore/Containers/CryArray.h>
#include <CryCore/Memory/TempAllocator.h>
#include <CryCore/StlUtils.h>
#include <CryEntitySystem/IEntity.h>
#include <CryNetwork/IShardSupervisorService.h>
#include <CryNetwork/IUniverseHierarchyService.h>
#include <CryNetwork/NetAddress.h>
#include <CryShardSupervisor/ShardSupervisorConfig.h>
#include <CrySystem/ICIGServices.h>
#include <CrySystem/IConfigService.h>
#include <CrySystem/IEtcdConfigAdmin.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CryThreading/CryThread.h>
#include <EASTL/sort.h>
#include <jansson.h>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/IReplicationView.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationLayer.h"
#include "Replication/ReplicationModel.h"
#include "Utils/FunctorQueue.h"

STerritoryManagerLegacyConfig::STerritoryManagerLegacyConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "network", "territories", "Legacy Territory Manager settings")
	, isolate_solar_systems(this, "isolate_solar_systems", false)
	, use_static_assignment(this, "use_static_assignment", true)
	, default_config_file(this, "default_config_file", "star-services/territories/sta1-pyr1-nyx2.json")
	, seed_configuration(this, "seed_configuration", true)
{
}

StartupConfig::SAutoRegisterConfig<STerritoryManagerLegacyConfig> g_AutoRegConfigSTerritoryManagerLegacyConfig;

CTerritoryManagerLegacy::CTerritoryManagerLegacy(CReplicationModel* pModel, ETerritoryMode initialMode)
	: m_config(&gEnv->pStartupConfig->GetConfig<STerritoryManagerLegacyConfig>())
	, m_bConfigInitialized(false)
	, m_pModel(pModel)
	, m_territoryMode(initialMode)
{
	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Legacy TerritoryManager Enabled",
		"Initializing the legacy territory manager in mode $$",
		cigTraceFld_ulong<cigTraceFldDef_UInt>("territoryMode", static_cast<unsigned long>(m_territoryMode)));
}

CTerritoryManagerLegacy::~CTerritoryManagerLegacy()
{
}

void CTerritoryManagerLegacy::OnSubscription(std::shared_ptr<IReplicationView> pView)
{
	if (pView->GetRemoteHostType() != EHostType::GameServer)
	{
		return;
	}

	if (CNetCVars::Get().net_territory_register_server_only_on_ready_for_streaming >= 1)
	{
		if (!m_territories.empty() && m_config->use_static_assignment.m_value)
		{
			bool foundAvailableGroup = false;
			for (const STerritoryGroup& group : m_territoryGroups)
			{
				if (group.m_pServerView.expired())
				{
					const char* szClaimLabel = pView->GetUnitClaimLabel();
					if (group.m_fleetUnitClaimLabel.compare(szClaimLabel) == 0 ||
						CNetCVars::Get().net_territory_ignore_unit_claim_labels != 0)
					{
						foundAvailableGroup = true;
						break;
					}
				}
			}

			if (!foundAvailableGroup)
			{
				std::weak_ptr<IReplicationView> pWeakServerView = pView;
				m_pModel->m_functorQueue.Push([pWeakServerView]()
				{
					if (std::shared_ptr<IReplicationView> pLockedView = pWeakServerView.lock())
					{
						pLockedView->Disconnect(SDisconnectionInfo(30026, "No territory available to be assigned to this view"));
					}
				});
			}
		}
		return;
	}

	OnGameServerSubscription(std::move(pView));
}

void CTerritoryManagerLegacy::OnReadyForStreaming(std::shared_ptr<IReplicationView> pView)
{
	if (pView->GetRemoteHostType() != EHostType::GameServer)
	{
		CRY_ASSERT_MESSAGE(false, "Should only be called for remote game servers");
		return;
	}

	if (CNetCVars::Get().net_territory_register_server_only_on_ready_for_streaming >= 1)
	{
		OnGameServerSubscription(pView);
	}

	const unsigned int connectionIndex = pView->GetConnectionId().GetIndex();
	MapTerritoriesToConnectionIndexForServer(pView, connectionIndex);
}

void CTerritoryManagerLegacy::OnGameServerSubscription(std::shared_ptr<IReplicationView> pServerView)
{
	bool assigned = false;
	if (m_config->use_static_assignment.m_value)
	{
		if (!m_territories.empty())
		{
			assigned = AssignOrphanGroupToView(pServerView);
		}
		else
		{
			m_preRegisteredServerViews.push_back(std::weak_ptr<IReplicationView>(pServerView));
			assigned = true;
		}
	}
	else
	{
		bool hasUnassignedTerritory = m_territories.empty();
		if (!hasUnassignedTerritory)
		{
			for (const std::pair<const EntityId, STerritory>& entry : m_territories)
			{
				if (entry.second.m_pWeakServerView.expired())
				{
					hasUnassignedTerritory = true;
					break;
				}
			}
		}

		if (hasUnassignedTerritory)
		{
			CreateNewGroup(std::weak_ptr<IReplicationView>(pServerView));
			assigned = true;
		}
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Server View Registration",
		"Server view $$ registered",
		pServerView->GetRemoteNetworkNodeId());

	if (!assigned)
	{
		std::weak_ptr<IReplicationView> pWeakServerView = pServerView;
		m_pModel->m_functorQueue.Push([pWeakServerView]()
		{
			if (std::shared_ptr<IReplicationView> pLockedView = pWeakServerView.lock())
			{
				pLockedView->Disconnect(SDisconnectionInfo(30026, "No territory available to be assigned to this view"));
			}
		});
	}
}

void CTerritoryManagerLegacy::OnGameServerUnsubscription(std::shared_ptr<IReplicationView> pServerView)
{
	eastl::vector<STerritoryGroup>::iterator it = m_territoryGroups.begin();
	for (; it != m_territoryGroups.end(); ++it)
	{
		if (it->m_pServerView.lock() == pServerView)
		{
			break;
		}
	}

	bool found = false;
	if (it != m_territoryGroups.end())
	{
		AssignGroupToView(*it, std::weak_ptr<IReplicationView>());
		if (!m_config->use_static_assignment.m_value)
		{
			CryAutoLock<CIGCriticalSection> lock(m_territoryGroupsLock);
			m_territoryGroups.erase(it);
		}
		found = true;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Server View Unregistration",
		"Server view $$ $$",
		pServerView->GetRemoteNetworkNodeId(),
		found ? "unregistered" : "not found");
}

bool CTerritoryManagerLegacy::IsValidTerritoryRoot(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	if (m_territoryMode == ETerritoryMode::ZoneHosts)
	{
		if (!pRepEnt->HasFlags(ENTITY_FLAG_ZONE_HOST))
		{
			return false;
		}
		return pRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE) || (pRepEnt->GetModifiers() & 0x800u) != 0;
	}

	if (!pRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE) || !pRepEnt->HasFlags(ENTITY_FLAG_ZONE_HOST))
	{
		return false;
	}

	if (pRepEnt->GetEntityClassCRC() == 1201409309u)
	{
		return true;
	}

	if (m_territoryMode == ETerritoryMode::UnstreamableZoneHosts)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt->GetParent();
		if (pParent.IsValid() && pParent->GetEntityClassCRC() == 1201409309u)
		{
			return true;
		}
		return false;
	}

	if (m_territoryMode == ETerritoryMode::PlanetsAndMoons)
	{
		return pRepEnt->GetEntityClassCRC() == 2556207422u;
	}

	return m_territories.find(pRepEnt->GetEntityId()) != m_territories.end();
}

EntityId CTerritoryManagerLegacy::FindTerritoryFromEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	if (pRepEnt.IsValid())
	{
		CigPODWeakPtr<const CReplicatedEntity> pCurrRoot = pRepEnt->GetAuthorityRoot();
		while (pCurrRoot.IsValid())
		{
			const EntityId candidateId = pCurrRoot->GetEntityId();
			if (m_territories.find(candidateId) != m_territories.end())
			{
				return candidateId;
			}

			const CigPODWeakPtr<const CReplicatedEntity> pParent = pCurrRoot->GetParent();
			if (pParent.IsValid())
			{
				pCurrRoot = pParent->GetAuthorityRoot();
			}
			else
			{
				pCurrRoot = CigPODWeakPtr<const CReplicatedEntity>();
			}
		}
	}

	cigTrace(
		static_cast<ESeverity>(4),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territory Not Found",
		"Territory not found in the hierarchy of entity $$",
		pRepEnt->GetEntityId());

	return INVALID_ENTITYID;
}

EntityId CTerritoryManagerLegacy::FindTerritorySolarSystem(EntityId entityId) const
{
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(entityId);
	while (pRepEnt.IsValid())
	{
		if (pRepEnt->GetEntityClassCRC() == 1201409309u)
		{
			return pRepEnt->GetEntityId();
		}

		const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt->GetParent();
		if (pParent.IsValid())
		{
			pRepEnt = pParent->GetAuthorityRoot();
		}
		else
		{
			pRepEnt = CigPODWeakPtr<const CReplicatedEntity>();
		}
	}

	return INVALID_ENTITYID;
}

void CTerritoryManagerLegacy::AssignTerritoryToGroup(EntityId territoryId, STerritoryGroup& group)
{
	CRY_ASSERT(m_config->use_static_assignment.m_value || !group.m_pServerView.expired());

	if (std::find(group.m_territories.begin(), group.m_territories.end(), territoryId) == group.m_territories.end())
	{
		group.m_territories.push_back(territoryId);
		group.m_totalWeight += m_territoryWeights[territoryId];

		if (group.m_solarSystemRoot == INVALID_ENTITYID)
		{
			group.m_solarSystemRoot = FindTerritorySolarSystem(territoryId);
		}

		UpdateTerritoryLookup(territoryId, group.m_pServerView);
	}
}

std::weak_ptr<IReplicationView> CTerritoryManagerLegacy::GetOrAssignTerritoryServerView(EntityId territoryId)
{
	cig::phmap_adapter::node_hash_map<EntityId, STerritory, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator it = m_territories.find(territoryId);
	if (it == m_territories.end())
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (!it->second.m_pWeakServerView.expired() || m_config->use_static_assignment.m_value)
	{
		return it->second.m_pWeakServerView;
	}

	return AssignOrphanTerritoryToGroup(territoryId);
}

CTerritoryManagerLegacy::STerritoryGroup& CTerritoryManagerLegacy::CreateNewGroup(std::weak_ptr<IReplicationView> pServerView)
{
	STerritoryGroup group;
	group.m_pServerView = pServerView;
	group.m_wasEverAssigned = !pServerView.expired();

	if (std::shared_ptr<IReplicationView> pView = pServerView.lock())
	{
		group.m_name.Format("Territory %u", pView->GetConnectionId().GetIndex());
	}
	else
	{
		group.m_name.Format("Territory %zu", m_territoryGroups.size());
	}

	CryAutoLock<CIGCriticalSection> lock(m_territoryGroupsLock);
	m_territoryGroups.push_back(std::move(group));
	return m_territoryGroups.back();
}

std::weak_ptr<IReplicationView> CTerritoryManagerLegacy::AssignOrphanTerritoryToGroup(EntityId territoryId)
{
	cig::phmap_adapter::node_hash_map<EntityId, STerritory, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator it = m_territories.find(territoryId);
	if (it == m_territories.end())
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (!it->second.m_pWeakServerView.expired())
	{
		return it->second.m_pWeakServerView;
	}

	if (!m_territoryGroups.empty())
	{
		std::vector<STerritoryGroup*, TempAllocator<STerritoryGroup*>> candidateGroups;
		candidateGroups.reserve(m_territoryGroups.size());

		for (STerritoryGroup& group : m_territoryGroups)
		{
			if (!m_config->use_static_assignment.m_value && group.m_pServerView.expired())
			{
				continue;
			}

			if (m_config->isolate_solar_systems.m_value &&
				group.m_solarSystemRoot != INVALID_ENTITYID &&
				group.m_solarSystemRoot != FindTerritorySolarSystem(territoryId))
			{
				continue;
			}

			candidateGroups.push_back(&group);
		}

		if (candidateGroups.empty())
		{
			for (STerritoryGroup& group : m_territoryGroups)
			{
				if (m_config->use_static_assignment.m_value || !group.m_pServerView.expired())
				{
					candidateGroups.push_back(&group);
				}
			}
		}

		if (!candidateGroups.empty())
		{
			std::sort(candidateGroups.begin(), candidateGroups.end(), [](const STerritoryGroup* lhs, const STerritoryGroup* rhs)
			{
				return lhs->m_totalWeight < rhs->m_totalWeight;
			});

			STerritoryGroup* pBestGroup = candidateGroups.front();
			AssignTerritoryToGroup(territoryId, *pBestGroup);
			return pBestGroup->m_pServerView;
		}
	}

	return std::weak_ptr<IReplicationView>();
}

bool CTerritoryManagerLegacy::AssignOrphanGroupToView(std::shared_ptr<IReplicationView> pServerView)
{
	CRY_ASSERT(!m_territories.empty());

	for (STerritoryGroup& group : m_territoryGroups)
	{
		if (group.m_pServerView.expired())
		{
			const char* szClaimLabel = pServerView->GetUnitClaimLabel();
			if (group.m_fleetUnitClaimLabel.compare(szClaimLabel) == 0 ||
				CNetCVars::Get().net_territory_ignore_unit_claim_labels != 0)
			{
				AssignGroupToView(group, pServerView);
				return true;
			}
		}
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territory Assignment",
		"Orphan territory not found for server view $$",
		pServerView->GetRemoteNetworkNodeId());

	return false;
}

void CTerritoryManagerLegacy::AssignGroupToView(STerritoryGroup& group, std::weak_ptr<IReplicationView> pWeakServerView)
{
	group.m_pServerView = pWeakServerView;
	group.m_wasEverAssigned = group.m_wasEverAssigned || !group.m_pServerView.expired();
	UpdateTerritoriesLookupFromGroup(group);
}

void CTerritoryManagerLegacy::UpdateTerritoriesLookupFromGroup(const STerritoryGroup& group)
{
	for (const EntityId territoryId : group.m_territories)
	{
		UpdateTerritoryLookup(territoryId, group.m_pServerView);
	}
}

void CTerritoryManagerLegacy::UpdateTerritoryLookup(EntityId territoryId, std::weak_ptr<IReplicationView> pWeakServerView)
{
	CRY_ASSERT(territoryId != INVALID_ENTITYID);

	std::shared_ptr<IReplicationView> pNewView = pWeakServerView.lock();
	const float weight = m_territoryWeights[territoryId];

	std::shared_ptr<IReplicationView> pPrevView;
	cig::phmap_adapter::node_hash_map<EntityId, STerritory, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator it = m_territories.find(territoryId);
	if (it != m_territories.end())
	{
		pPrevView = it->second.m_pWeakServerView.lock();
		it->second.m_pWeakServerView = pWeakServerView;
	}
	else
	{
		m_territories[territoryId].m_pWeakServerView = pWeakServerView;
	}

	const char* szTerritoryName = "<Missing Name>";
	cig::phmap_adapter::node_hash_map<EntityId, CryStringT<char>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator nameIt = m_territoryNames.find(territoryId);
	if (nameIt != m_territoryNames.end())
	{
		szTerritoryName = nameIt->second.c_str();
	}
	else
	{
		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(territoryId);
		if (pRepEnt.IsValid())
		{
			if (const char* szEntityName = pRepEnt->GetName())
			{
				szTerritoryName = szEntityName;
			}
		}
	}

	if (pPrevView != nullptr)
	{
		if (pNewView != nullptr)
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Territory Reassignment",
				"Reassigned territory $$ (name: $$, weight: $$) from View $$ to View $$",
				territoryId,
				cigTraceFld_text<cigTraceFldDef_Text>(nullptr, szTerritoryName),
				weight,
				pPrevView->GetRemoteNetworkNodeId(),
				pNewView->GetRemoteNetworkNodeId());
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Territory Unassignment",
				"Unassigned territory $$ (name: $$, weight: $$) from View $$",
				territoryId,
				cigTraceFld_text<cigTraceFldDef_Text>(nullptr, szTerritoryName),
				weight,
				pPrevView->GetRemoteNetworkNodeId());
		}
	}
	else if (pNewView != nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territory Assignment",
			"Assigned territory $$ (name: $$, weight: $$) to View $$",
			territoryId,
			cigTraceFld_text<cigTraceFldDef_Text>(nullptr, szTerritoryName),
			weight,
			pNewView->GetRemoteNetworkNodeId());
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territory Clearing",
			"Adding unassigned territory $$ (name: $$, weight: $$)",
			territoryId,
			cigTraceFld_text<cigTraceFldDef_Text>(nullptr, szTerritoryName),
			weight);
	}
}

bool CTerritoryManagerLegacy::ShouldAssignAuthority(std::shared_ptr<IReplicationView> pNewAuthorityView, CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity)
{
	if (!pNewAuthorityView || !pReplicatedEntity.IsValid())
	{
		return false;
	}

	const bool isStreamingRoot = pReplicatedEntity->GetParentAttachId() == 1186995890u &&
		(pReplicatedEntity->GetFlags() & (ENTITY_FLAG_REPLICATION_ROOT | ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED)) == ENTITY_FLAG_REPLICATION_ROOT;
	if (!isStreamingRoot && (pReplicatedEntity->GetModifiers() & 0x800u) == 0)
	{
		return false;
	}

	CRY_ASSERT(!pReplicatedEntity->HasFlags(ENTITY_FLAG_NOT_STREAMABLE));
	CRY_ASSERT(!pReplicatedEntity->HasAuthoritativeHost());

	const CigPODWeakPtr<const CReplicatedEntity> pParent = pReplicatedEntity->GetParent();
	if (!pParent.IsValid() || !pParent->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
	{
		return false;
	}

	const EntityId territoryId = FindTerritoryFromEntity(pParent);
	if (territoryId == INVALID_ENTITYID)
	{
		return false;
	}

	std::weak_ptr<IReplicationView> pWeakAssignedServerView = GetOrAssignTerritoryServerView(territoryId);
	std::shared_ptr<IReplicationView> pAssignedServerView = pWeakAssignedServerView.lock();
	if (pAssignedServerView == pNewAuthorityView)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Entity Authority Assignment",
			"Assigning authority of entity $$ to view $$ by territory",
			pReplicatedEntity->GetEntityId(),
			pNewAuthorityView->GetRemoteNetworkNodeId());
		return true;
	}

	if (pAssignedServerView != nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Entity Authority Temporal Assignment",
			"Assigning authority of entity $$ to view $$ until view $$ reclaims it",
			pReplicatedEntity->GetEntityId(),
			pNewAuthorityView->GetRemoteNetworkNodeId(),
			pAssignedServerView->GetRemoteNetworkNodeId());
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Entity Authority Temporal Assignment",
			"Assigning authority of entity $$ to view $$ until an unassigned territory view reclaims it",
			pReplicatedEntity->GetEntityId(),
			pNewAuthorityView->GetRemoteNetworkNodeId());
	}

	return true;
}

std::weak_ptr<IReplicationView> CTerritoryManagerLegacy::GetTerritoryServerViewForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity)
{
	if (!pReplicatedEntity.IsValid())
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (!m_config->use_static_assignment.m_value && pReplicatedEntity->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
	{
		return std::weak_ptr<IReplicationView>();
	}

	CigPODWeakPtr<const CReplicatedEntity> pCurrRoot = pReplicatedEntity->GetAuthorityRoot();
	while (pCurrRoot.IsValid())
	{
		if (pCurrRoot->GetTerritoryIndex() != 0xFFFF)
		{
			return GetOrAssignTerritoryServerView(pCurrRoot->GetEntityId());
		}

		const CigPODWeakPtr<const CReplicatedEntity> pParent = pCurrRoot->GetParent();
		if (pParent.IsValid())
		{
			pCurrRoot = pParent->GetAuthorityRoot();
		}
		else
		{
			pCurrRoot = CigPODWeakPtr<const CReplicatedEntity>();
		}
	}

	return std::weak_ptr<IReplicationView>();
}

unsigned int CTerritoryManagerLegacy::GetTerritoryServerConnectionIndexForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity)
{
	CigPODWeakPtr<const CReplicatedEntity> pCurrRoot = pReplicatedEntity->GetReplicationRoot();
	while (pCurrRoot.IsValid())
	{
		const uint16_t territoryIndex = pCurrRoot->GetTerritoryIndex();
		if (territoryIndex != 0xFFFF)
		{
			return m_authorityMappingVector[territoryIndex];
		}

		if (pCurrRoot->IsReplicationRoot())
		{
			const CigPODWeakPtr<const CReplicatedEntity> pParent = pCurrRoot->GetParent();
			pCurrRoot = pParent;
		}
		else
		{
			pCurrRoot = pCurrRoot->GetReplicationRoot();
		}
	}

	return 0xFFFFFFFFu;
}

void CTerritoryManagerLegacy::SetupTerritories(int numGroups, bool deferFinalize)
{
	if (!m_territories.empty() &&
		!(m_territoryMode == ETerritoryMode::ConfigurationFile && m_unresolvedStreamingGroups.empty()))
	{
		return;
	}

	m_pModel->GatherSolarSystemRoots(m_cachedSolarSystemRoots);

	switch (m_territoryMode)
	{
	case ETerritoryMode::Disabled:
		CRY_ASSERT_MESSAGE(false, "Territory Manager cannot exist and be in a disabled state");
		return;

	case ETerritoryMode::ConfigurationFile:
		SetupTerritoriesByConfigurationFileStart();
		return;

	case ETerritoryMode::SolarSystem:
		SetupTerritoriesBySolarSystem();
		break;

	case ETerritoryMode::UnstreamableZoneHosts:
		SetupTerritoriesByUnstreamableZoneHosts();
		break;

	case ETerritoryMode::PlanetsAndMoons:
	case ETerritoryMode::ZoneHosts:
		SetupTerritoriesByValidator();
		break;

	default:
		CRY_ASSERT_MESSAGE(false, "Territory Manager mode %d not implemented", static_cast<int>(m_territoryMode));
		return;
	}

	if (m_config->use_static_assignment.m_value)
	{
		int targetGroupCount = m_config->isolate_solar_systems.m_value ? static_cast<int>(m_cachedSolarSystemRoots.size()) : 1;
		const SShardSupervisorConfig& shardSupervisorConfig = gEnv->pStartupConfig->GetConfig<SShardSupervisorConfig>();
		int configuredGroupCount = shardSupervisorConfig.num_game_servers.m_value;
		if (configuredGroupCount < 0)
		{
			configuredGroupCount = static_cast<int>(m_preRegisteredServerViews.size());
		}
		if (targetGroupCount < configuredGroupCount)
		{
			targetGroupCount = configuredGroupCount;
		}
		if (numGroups > -1)
		{
			targetGroupCount = numGroups;
		}

		for (int i = targetGroupCount; i > 0; --i)
		{
			CreateNewGroup(std::weak_ptr<IReplicationView>());
		}

		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territories Setup",
			"Setting up $$ static territory groups",
			static_cast<unsigned long>(m_territoryGroups.size()));

		std::vector<EntityId, TempAllocator<EntityId>> orphanTerritories;
		for (const std::pair<const EntityId, STerritory>& entry : m_territories)
		{
			orphanTerritories.push_back(entry.first);
		}

		std::sort(orphanTerritories.begin(), orphanTerritories.end(), [this](const EntityId lhs, const EntityId rhs)
		{
			return m_territoryWeights[lhs] > m_territoryWeights[rhs];
		});

		for (const EntityId territoryId : orphanTerritories)
		{
			AssignOrphanTerritoryToGroup(territoryId);
		}
	}

	if (!deferFinalize)
	{
		FinalizeTerritories();
		AssignPreRegisteredServerViews();
	}
}

void CTerritoryManagerLegacy::SetupTerritoriesBySolarSystem()
{
	for (const EntityId systemRoot : m_cachedSolarSystemRoots)
	{
		m_territories.emplace(systemRoot, STerritory());
		m_territoryWeights.emplace(systemRoot, 1.0f);
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Setup",
		"Setting up $$ territories based on solar systems",
		static_cast<unsigned long>(m_territories.size()));
}

void CTerritoryManagerLegacy::SetupTerritoriesByUnstreamableZoneHosts()
{
	for (const EntityId solarSystemId : m_cachedSolarSystemRoots)
	{
		size_t totalEntityCount = 0;
		std::unordered_map<EntityId, size_t> eligibleEntities;
		eligibleEntities.emplace(solarSystemId, 1);

		const CigPODWeakPtr<const CReplicatedEntity> pSolarSystemRepEnt = m_pModel->ExternalGetReplicatedEntity(solarSystemId);
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : pSolarSystemRepEnt->GetChildren())
		{
			if (!pChild.IsValid())
			{
				continue;
			}

			size_t childEntityCount = 0;
			if (pChild->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
			{
				++childEntityCount;
				pChild->ForEachChildRecursive([&childEntityCount](CigPODWeakPtr<const CReplicatedEntity> pDescendant)
				{
					if (pDescendant->HasFlags(ENTITY_FLAG_NOT_STREAMABLE))
					{
						++childEntityCount;
						return true;
					}
					return false;
				});
			}

			if (IsValidTerritoryRoot(pChild))
			{
				eligibleEntities.emplace(pChild->GetEntityId(), childEntityCount);
			}
			else
			{
				eligibleEntities[solarSystemId] += childEntityCount;
			}

			totalEntityCount += childEntityCount;
		}

		for (const std::pair<const EntityId, size_t>& entry : eligibleEntities)
		{
			m_territories.emplace(entry.first, STerritory());
			const float weight = totalEntityCount > 0 ? static_cast<float>(entry.second) / static_cast<float>(totalEntityCount) : 0.0f;
			m_territoryWeights.emplace(entry.first, weight);
		}
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Setup",
		"Setting up $$ territories based on unstreamable zone hosts",
		static_cast<unsigned long>(m_territories.size()));
}

void CTerritoryManagerLegacy::SetupTerritoriesByValidator()
{
	for (const EntityId solarSystemId : m_cachedSolarSystemRoots)
	{
		size_t totalEntityCount = 0;
		std::unordered_map<EntityId, size_t> eligibleEntities;
		const CigPODWeakPtr<const CReplicatedEntity> pSolarSystemRepEnt = m_pModel->ExternalGetReplicatedEntity(solarSystemId);

		std::function<bool(CigPODWeakPtr<const CReplicatedEntity>)> checkEntity = [&](CigPODWeakPtr<const CReplicatedEntity> pEntity)
		{
			if (IsValidTerritoryRoot(pEntity))
			{
				size_t entitySubtreeCount = 1;
				pEntity->ForEachChildRecursive([&](CigPODWeakPtr<const CReplicatedEntity> pDescendant)
				{
					if (!IsValidTerritoryRoot(pDescendant))
					{
						++entitySubtreeCount;
						return true;
					}
					return false;
				});
				eligibleEntities.emplace(pEntity->GetEntityId(), entitySubtreeCount);
				totalEntityCount += entitySubtreeCount;
			}
			return true;
		};

		checkEntity(pSolarSystemRepEnt);
		pSolarSystemRepEnt->ForEachChildRecursive(checkEntity);

		for (const std::pair<const EntityId, size_t>& entry : eligibleEntities)
		{
			m_territories.emplace(entry.first, STerritory());
			const float weight = totalEntityCount > 0 ? static_cast<float>(entry.second) / static_cast<float>(totalEntityCount) : 0.0f;
			m_territoryWeights.emplace(entry.first, weight);
		}
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Setup",
		"Setting up $$ territories based on planets and moons",
		static_cast<unsigned long>(m_territories.size()));
}

void CTerritoryManagerLegacy::SetupTerritoriesByConfigurationFileStart()
{
	CRY_ASSERT(m_config->use_static_assignment.m_value);

	if (!m_pendingTerritoryGroups.empty())
	{
		return;
	}

	if (!m_bConfigInitialized)
	{
		InitializeTerritoryConfigWatch();
	}

	CRY_ASSERT(m_pendingTerritoryGroups.empty());
	CRY_ASSERT(m_unresolvedStreamingGroups.empty());

	{
		CryAutoLock<CIGCriticalSection> lock(m_configLock);
		m_pendingTerritoryGroups = m_currentConfig.m_territoryGroups;
		m_unresolvedStreamingGroups.assign(m_currentConfig.m_streamingGroups.begin(), m_currentConfig.m_streamingGroups.end());
	}

	if (m_pendingTerritoryGroups.empty())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
			"Territories Config Not Loaded",
			"Configuration was not loaded. Check the log to see all the file issues");
		return;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Setup",
		"Setting up $$ territories in $$ groups based on current configuration",
		static_cast<unsigned long>(m_unresolvedStreamingGroups.size()),
		static_cast<unsigned long>(m_pendingTerritoryGroups.size()));

	ICIGServicesInternal* pInternalServices = gEnv->pCIGServices->GetInternal();
	IUniverseHierarchyService* pUniverseHierarchy = pInternalServices->GetUniverseHierarchyService();
	if (pUniverseHierarchy == nullptr)
	{
		SetupTerritoriesByConfigurationFileFinish();
		return;
	}

	eastl::vector<size_t> superGuidIndexes;
	eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsRequest> superGuidsRequestList;

	for (size_t i = 0; i < m_unresolvedStreamingGroups.size(); ++i)
	{
		SStreamingGroupData& streamingGroup = m_unresolvedStreamingGroups[i];
		if (streamingGroup.m_resolved)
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

	CFutureHandle handle = resolveFuture.OnResolved(
		[this, superGuidIndexes = std::move(superGuidIndexes)](CigResult<eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsResponse>, CigError>&& result) mutable
		{
			if (!result)
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
					"SuperGUIDs Resolution Failed",
					"Universe Hierarchy Service failed to resolve the provided SuperGUIDs. Error: $$",
					result.GetError());

				m_pendingTerritoryGroups.clear();
				m_unresolvedStreamingGroups.clear();
				return;
			}

			eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsResponse> resolvedResponses = result.GetSuccess();
			for (size_t superGuidIndex = 0; superGuidIndex < resolvedResponses.size(); ++superGuidIndex)
			{
				CRY_ASSERT(superGuidIndex < superGuidIndexes.size());
				const size_t groupIdx = superGuidIndexes[superGuidIndex];
				SStreamingGroupData& streamingGroup = m_unresolvedStreamingGroups[groupIdx];
				const IUniverseHierarchyService::SResolveSuperGUIDsResponse& response = resolvedResponses[superGuidIndex];

				if (response.remainingSuperGUID.empty())
				{
					streamingGroup.m_entityId = response.entityId;
					streamingGroup.m_resolved = true;
				}
				else
				{
					cigFld::ContentList guidList(10);
					guidList.AddContent("Full SuperGUID: ", 0);
					for (const CryGUID& guid : streamingGroup.m_superGUID.GetGuids())
					{
						guidList.AddContent("$$", 1, guid.ToString().c_str());
					}
					guidList.AddContent(" Remaining: ", 0);
					for (const CryGUID& guid : response.remainingSuperGUID)
					{
						guidList.AddContent("$$", 1, guid.ToString().c_str());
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

			m_pModel->m_functorQueue.Push([this]()
			{
				SetupTerritoriesByConfigurationFileFinish();
			});
		});
	handle.Detach();
}

void CTerritoryManagerLegacy::SetupTerritoriesByConfigurationFileFinish()
{
	{
		CryAutoLock<CIGCriticalSection> lock(m_territoryGroupsLock);

		std::vector<EntityId, TempAllocator<EntityId>> territoryIds;
		for (const std::pair<const EntityId, STerritory>& entry : m_territories)
		{
			territoryIds.push_back(entry.first);
		}

		for (const EntityId territoryId : territoryIds)
		{
			const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->GetReplicatedEntity(territoryId);
			CRY_ASSERT(pRepEnt->IsTerritoryRoot());
			if (pRepEnt.IsValid())
			{
				CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRepEnt)->SetTerritoryIndex(0xFFFF);
			}
		}

		m_territories.clear();
		m_territoryNames.clear();
		m_territoryWeights.clear();
		m_territoryGroups.swap(m_pendingTerritoryGroups);
		m_authorityMappingVector.resize(0);
	}

	for (const SStreamingGroupData& streamingGroup : m_unresolvedStreamingGroups)
	{
		if (streamingGroup.m_resolved && streamingGroup.m_entityId != INVALID_ENTITYID)
		{
			if (!streamingGroup.m_name.empty())
			{
				m_territoryNames[streamingGroup.m_entityId] = streamingGroup.m_name;
			}
			AssignTerritoryToGroup(streamingGroup.m_entityId, m_territoryGroups[streamingGroup.m_groupIndex]);
		}
		else
		{
			cigFld::ContentList guidList(10);
			guidList.AddContent("Full SuperGUID: ", 0);
			for (const CryGUID& guid : streamingGroup.m_superGUID.GetGuids())
			{
				guidList.AddContent("$$", 1, guid.ToString().c_str());
			}

			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(31), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
				"Unresolved Streaming Group",
				"Streaming Group used as territory has not been resolved to a valid entity id. Name:\"$$\" SuperGUID:",
				cigTraceFld_text<cigTraceFldDef_Asset>(nullptr, streamingGroup.m_name.c_str()),
				cigTraceFld_text<cigTraceFldDef_Text>(nullptr, streamingGroup.m_name.c_str()),
				guidList);
		}
	}

	stl::find_and_erase_all_if(m_territoryGroups, [](const STerritoryGroup& group)
	{
		return group.m_territories.empty();
	});

	if (IShardSupervisorService* pShardSupervisor = gEnv->pCIGServices->GetInternal()->GetShardSupervisorService())
	{
		cig::phmap_adapter::node_hash_map<CryStringT<char>, int, cig::hash<CryStringT<char>>, cig::equal_to<CryStringT<char>>, eastl::allocator> units;
		for (const STerritoryGroup& group : m_territoryGroups)
		{
			std::pair<cig::phmap_adapter::node_hash_map<CryStringT<char>, int, cig::hash<CryStringT<char>>, cig::equal_to<CryStringT<char>>, eastl::allocator>::iterator, bool> inserted = units.try_emplace(group.m_fleetUnitClaimLabel, 1);
			if (!inserted.second)
			{
				++inserted.first->second;
			}
		}

		eastl::vector<SUnitRequest> scalingProposal;
		for (const std::pair<const CryStringT<char>, int>& unitEntry : units)
		{
			SUnitRequest unitRequest;
			unitRequest.scalingLabel = unitEntry.first;
			unitRequest.numUnits = unitEntry.second;
			scalingProposal.push_back(std::move(unitRequest));
		}

		pShardSupervisor->SetScalingProposal(scalingProposal);
	}

	for (size_t i = 0; i < m_pendingTerritoryGroups.size(); ++i)
	{
		STerritoryGroup& prevGroup = m_pendingTerritoryGroups[i];
		if (i < m_territoryGroups.size())
		{
			STerritoryGroup& newGroup = m_territoryGroups[i];
			if (prevGroup.m_fleetUnitClaimLabel != newGroup.m_fleetUnitClaimLabel)
			{
				if (std::shared_ptr<IReplicationView> pView = prevGroup.m_pServerView.lock())
				{
					pView->Disconnect(SDisconnectionInfo(30026, "Assigned territory fleet label changed"));
				}
				continue;
			}

			if (prevGroup.m_territories == newGroup.m_territories)
			{
				newGroup.m_pServerView = prevGroup.m_pServerView;
				UpdateTerritoriesLookupFromGroup(newGroup);
				continue;
			}

			if (std::shared_ptr<IReplicationView> pView = prevGroup.m_pServerView.lock())
			{
				pView->Disconnect(SDisconnectionInfo(30026, "Assigned territory list changed"));
			}
		}
		else
		{
			if (std::shared_ptr<IReplicationView> pView = prevGroup.m_pServerView.lock())
			{
				pView->Disconnect(SDisconnectionInfo(30026, "Assigned territory has been removed"));
			}
		}
	}

	m_unresolvedStreamingGroups.clear();
	m_pendingTerritoryGroups.clear();

	FinalizeTerritories();
	AssignPreRegisteredServerViews();

	for (const STerritoryGroup& group : m_territoryGroups)
	{
		for (const EntityId territoryId : group.m_territories)
		{
			CRY_ASSERT(m_territories[territoryId].m_pWeakServerView.lock() == group.m_pServerView.lock());
		}
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
		"Territories Setup Finished",
		"Finished setting up the territories");
}

void CTerritoryManagerLegacy::FinalizeTerritories()
{
	m_authorityMappingVector.resize(0);
	m_authorityMappingVector.resize(m_territories.size(), 0xFFFFFFFFu);

	uint16_t territoryIndex = 0;
	for (std::pair<const EntityId, STerritory>& entry : m_territories)
	{
		entry.second.m_index = territoryIndex;

		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->GetReplicatedEntity(entry.first);
		CRY_ASSERT_MESSAGE(pRepEnt.IsValid(), "Territories need to reference an existing Replicated Entity");
		CRY_ASSERT(!pRepEnt->IsTerritoryRoot());
		if (pRepEnt.IsValid())
		{
			CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(pRepEnt)->SetTerritoryIndex(territoryIndex);
		}

		if (std::shared_ptr<IReplicationView> pView = entry.second.m_pWeakServerView.lock())
		{
			if (!pView->IsDying() && (pView->GetReplicationViewEvents() & 8u) != 0)
			{
				m_authorityMappingVector[entry.second.m_index] = pView->GetConnectionId().GetIndex();
			}
		}

		++territoryIndex;
	}
}

void CTerritoryManagerLegacy::MapTerritoriesToConnectionIndexForServer(std::shared_ptr<IReplicationView> pServerView, unsigned int connectionIndex)
{
	for (const STerritoryGroup& group : m_territoryGroups)
	{
		if (group.m_pServerView.lock() == pServerView)
		{
			for (const EntityId territoryId : group.m_territories)
			{
				const STerritory& territory = m_territories.find(territoryId)->second;
				m_authorityMappingVector[territory.m_index] = connectionIndex;
			}
		}
	}
}

void CTerritoryManagerLegacy::AssignPreRegisteredServerViews()
{
	for (const std::weak_ptr<IReplicationView>& pWeakView : m_preRegisteredServerViews)
	{
		if (std::shared_ptr<IReplicationView> pView = pWeakView.lock())
		{
			if (!AssignOrphanGroupToView(pView))
			{
				pView->Disconnect(SDisconnectionInfo(30026, "No territory available to be assigned to this view"));
			}
		}
	}
	m_preRegisteredServerViews.clear();
}

bool CTerritoryManagerLegacy::GetTerritoryNameForView(std::shared_ptr<IReplicationView> pView, CryStackStringT<char, 512>& outName) const
{
	CryAutoLock<CIGCriticalSection> lock(const_cast<CIGCriticalSection&>(m_territoryGroupsLock));

	for (const STerritoryGroup& group : m_territoryGroups)
	{
		if (group.m_pServerView.lock() == pView)
		{
			outName = group.m_name.c_str();
			return true;
		}
	}

	if (m_territoryMode == ETerritoryMode::Disabled)
	{
		outName = "unassigned";
		return true;
	}

	return false;
}

bool CTerritoryManagerLegacy::LoadTerritoryConfiguration(const char* data, const char* source)
{
	CryAutoLock<CIGCriticalSection> lock(m_configLock);

	m_currentConfig.m_territoryGroups.clear();
	m_currentConfig.m_streamingGroups.clear();

	json_error_t jsonError;
	json_t* pRoot = json_loads(data, 0, &jsonError);
	if (pRoot == nullptr)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
			"Territories Config Load Error",
			"Failed to read '$$': Line: $$. Error: $$",
			cigTraceFld_text<cigTraceFldDef_Filename>(nullptr, source),
			jsonError.line,
			cigTraceFld_text<cigTraceFldDef_Error>(nullptr, jsonError.text));
		return false;
	}

	json_t* pTerritoriesArray = json_object_get(pRoot, "Territories");
	if (pTerritoriesArray != nullptr)
	{
		const size_t numTerritories = json_array_size(pTerritoriesArray);
		m_currentConfig.m_territoryGroups.reserve(numTerritories);

		for (size_t i = 0; i < numTerritories; ++i)
		{
			json_t* pTerritoryObj = json_array_get(pTerritoriesArray, i);
			json_t* pNameObj = json_object_get(pTerritoryObj, "Name");
			json_t* pClaimLabelObj = json_object_get(pTerritoryObj, "UnitClaimLabel");
			json_t* pStreamingGroupsObj = json_object_get(pTerritoryObj, "StreamingGroups");

			if (pNameObj != nullptr && pClaimLabelObj != nullptr && pStreamingGroupsObj != nullptr)
			{
				STerritoryGroup group;
				group.m_name = json_string_value(pNameObj);
				group.m_fleetUnitClaimLabel = json_string_value(pClaimLabelObj);
				m_currentConfig.m_territoryGroups.push_back(std::move(group));

				const size_t numStreamingGroups = json_array_size(pStreamingGroupsObj);
				for (size_t j = 0; j < numStreamingGroups; ++j)
				{
					json_t* pGroupObj = json_array_get(pStreamingGroupsObj, j);
					json_t* pGroupNameObj = json_object_get(pGroupObj, "Name");
					json_t* pLocationIdObj = json_object_get(pGroupObj, "LocationID");
					json_t* pSuperGuidObj = json_object_get(pGroupObj, "SuperGUID");
					json_t* pEntityIdObj = json_object_get(pGroupObj, "EntityID");

					if (pGroupNameObj != nullptr)
					{
						SStreamingGroupData streamingGroup;
						streamingGroup.m_groupIndex = static_cast<int>(i);
						streamingGroup.m_name = json_string_value(pGroupNameObj);
						streamingGroup.m_locationId = pLocationIdObj != nullptr ? static_cast<uint32_t>(json_integer_value(pLocationIdObj)) : 0u;

						if (pSuperGuidObj != nullptr)
						{
							const char* szSuperGuid = json_string_value(pSuperGuidObj);
							streamingGroup.m_superGUID.Construct(NET_ROOT_ENTITYID, szSuperGuid);
						}

						if (pEntityIdObj != nullptr)
						{
							streamingGroup.m_entityId = EntityId(static_cast<EntityId::ValueType>(json_integer_value(pEntityIdObj)));
							streamingGroup.m_resolved = true;
						}

						m_currentConfig.m_streamingGroups.push_back(std::move(streamingGroup));
					}
					else
					{
						cigTrace(
							static_cast<ESeverity>(4),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
							"Territories Config Error",
							"Territory #$$ has empty streaming group #$$. Skipping. Source: $$",
							i,
							j,
							cigTraceFld_text<cigTraceFldDef_Filename>(nullptr, source));
					}
				}
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(4),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territories Config Error",
					"Territory #$$ is invalid (missing attributes). Skipping. Source $$",
					i,
					cigTraceFld_text<cigTraceFldDef_Filename>(nullptr, source));
			}
		}
	}

	json_decref(pRoot);

	if (m_currentConfig.m_territoryGroups.empty())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
			"Territories Config Load Error",
			"Source: '$$' file did not define any Territories",
			cigTraceFld_text<cigTraceFldDef_Filename>(nullptr, source));
		return false;
	}

	return true;
}

CFuture<CigOptionalErrorResult<CigError>> CTerritoryManagerLegacy::WriteCurrentTerritoryConfigurationFile(const char* file) const
{
	ICIGServicesInternal* pInternalServices = gEnv->pCIGServices->GetInternal();
	IUniverseHierarchyService* pUniverseHierarchy = pInternalServices->GetUniverseHierarchyService();
	if (pUniverseHierarchy == nullptr)
	{
		CRY_ASSERT_MESSAGE(pUniverseHierarchy, "pUniverseHierarchy");
		return CFuture<CigOptionalErrorResult<CigError>>::CreateReady(
			CigOptionalErrorResult<CigError>(CigError::Create(grpc::StatusCode::INTERNAL, "IUniverseHierarchyService not available!")));
	}

	eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsRequest> resolveRequest;
	for (const STerritoryGroup& group : m_territoryGroups)
	{
		for (const EntityId territoryId : group.m_territories)
		{
			IUniverseHierarchyService::SResolveEntityGEIDsRequest req;
			req.entityId = territoryId;
			req.relativeToEntityId = NET_ROOT_ENTITYID;
			req.bIncludeMetadata = true;
			resolveRequest.push_back(req);
		}
	}

	CFuture<CigResult<eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>, CigError>> resolveFuture =
		pUniverseHierarchy->ResolveEntityGEIDs(gEnv->GetShardId(), resolveRequest, true, 120);

	return resolveFuture.Map(
		[this, fileName = CryStringT<char>(file)](CigResult<eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>, CigError>&& result) -> CigOptionalErrorResult<CigError>
		{
			if (!result)
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(173) },
					"EntityGEID Resolution Failed",
					"Universe Hierarchy Service failed to resolve the provided EntityIDs. Error: $$",
					result.GetError());
				return CigOptionalErrorResult<CigError>(result.GetError());
			}

			eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse> superGuids = result.GetSuccess();

			struct SEntityInfo
			{
				CryStackStringT<char, 37> szSuperGuid;
				const IUniverseHierarchyService::SEntityMetadata* pMetadata = nullptr;
			};

			struct SEntityInfoResolver
			{
				const eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>& m_entries;

				SEntityInfo operator()(EntityId id) const
				{
					SEntityInfo entityInfo;
					for (const IUniverseHierarchyService::SResolveEntityGEIDsResponse& entry : m_entries)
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

			eastl::vector<const STerritoryGroup*> sortedGroups;
			sortedGroups.reserve(m_territoryGroups.size());
			for (const STerritoryGroup& group : m_territoryGroups)
			{
				sortedGroups.push_back(&group);
			}
			eastl::sort(sortedGroups.begin(), sortedGroups.end(), [](const STerritoryGroup* lhs, const STerritoryGroup* rhs)
			{
				return lhs->m_name < rhs->m_name;
			});

			json_t* pJsonRoot = json_object();
			json_t* pTerritoriesArray = json_array();
			json_object_set_new(pJsonRoot, "Territories", pTerritoriesArray);

			for (const STerritoryGroup* pGroup : sortedGroups)
			{
				if (pGroup->m_territories.empty())
				{
					continue;
				}

				json_t* pTerritoryObj = json_object();
				json_array_append_new(pTerritoriesArray, pTerritoryObj);

				json_t* pStreamingGroupsArray = json_array();
				json_object_set_new(pTerritoryObj, "UnitClaimLabel", json_string(pGroup->m_fleetUnitClaimLabel.c_str()));
				json_object_set_new(pTerritoryObj, "Name", json_string(pGroup->m_name.c_str()));
				json_object_set_new(pTerritoryObj, "StreamingGroups", pStreamingGroupsArray);

				for (const EntityId territoryId : pGroup->m_territories)
				{
					const SEntityInfo entityInfo = resolveEntityInfo(territoryId);
					if (entityInfo.szSuperGuid.empty())
					{
						const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(territoryId);
						const char* szEntityName = pRepEnt.IsValid() ? pRepEnt->GetName() : nullptr;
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
							territoryId);
						continue;
					}

					json_t* pGroupObj = json_object();
					json_array_append_new(pStreamingGroupsArray, pGroupObj);

					const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(territoryId);
					const char* szName = pRepEnt.IsValid() ? pRepEnt->GetName() : nullptr;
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
				return CigOptionalErrorResult<CigError>(CigError::Create(grpc::StatusCode::INTERNAL, "Failed to write territory config file"));
			}

			return CigOptionalErrorResult<CigError>();
		});
}

void CTerritoryManagerLegacy::InitializeTerritoryConfigWatch()
{
	CRY_ASSERT(!m_bConfigInitialized);

	ICIGServicesExternal* pExternalServices = gEnv->pCIGServices->GetExternal();
	IConfigService* pConfigService = pExternalServices->GetConfigService();
	if (pConfigService == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "pConfigService");
		return;
	}

	SEtcdConfig territories;
	bool loadedFromService = false;

	CigResult<SEtcdConfig, CigError> configResult = pConfigService->GetConfig("network", "territories");
	if (configResult)
	{
		territories = configResult.GetSuccess();
		if (LoadTerritoryConfiguration(territories.value.c_str(), territories.id.c_str()))
		{
			loadedFromService = true;
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
				"Territory Config Loaded",
				"Config '$$' (Version $$) loaded. $$ territory groups and $$ streaming groups",
				cigTraceFld_text<cigTraceFldDef_Id>(nullptr, territories.id.c_str()),
				cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(territories.version).c_str()),
				m_currentConfig.m_territoryGroups.size(),
				m_currentConfig.m_streamingGroups.size());
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
				"Territory Config Error",
				"Config '$$' (Version $$) failed to load!",
				cigTraceFld_text<cigTraceFldDef_Id>(nullptr, territories.id.c_str()),
				cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(territories.version).c_str()));
		}
	}

	if (!loadedFromService)
	{
		const char* szDefaultFile = m_config->default_config_file.m_value;
		FILE* pFile = std::fopen(szDefaultFile, "rb");
		if (pFile != nullptr)
		{
			std::fseek(pFile, 0, SEEK_END);
			const long fileSize = std::ftell(pFile);
			std::fseek(pFile, 0, SEEK_SET);

			eastl::vector<char> fileData;
			if (fileSize > 0)
			{
				fileData.resize(static_cast<size_t>(fileSize) + 1);
				std::fread(fileData.data(), 1, static_cast<size_t>(fileSize), pFile);
				fileData[static_cast<size_t>(fileSize)] = '\0';
			}
			std::fclose(pFile);

			const char* szFileData = fileData.empty() ? "" : fileData.data();
			if (LoadTerritoryConfiguration(szFileData, szDefaultFile))
			{
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Default Config Loaded",
					"Config '$$' (Version $$) loaded. $$ territory groups and $$ streaming groups",
					cigTraceFld_text<cigTraceFldDef_Id>(nullptr, territories.id.c_str()),
					cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(territories.version).c_str()),
					m_currentConfig.m_territoryGroups.size(),
					m_currentConfig.m_streamingGroups.size());

				if (m_config->seed_configuration.m_value &&
					!configResult &&
					configResult.GetError().GetErrorCode() == grpc::StatusCode::NOT_FOUND)
				{
					territories.key = "network";
					territories.id = "territories";
					territories.value = szFileData;

					SConfigParams configParams{};
					configParams.productName = gEnv->szProductName;

					ICIGServicesInternal* pInternalServices = gEnv->pCIGServices->GetInternal();
					IEtcdConfigAdmin* pConfigAdmin = pInternalServices->GetConfigServiceAdmin();
					CFuture<CigResult<SEtcdConfigVersion, CigError>> upsertFuture = pConfigAdmin->UpsertConfig(configParams, territories);

					CFutureHandle handle = upsertFuture.OnResolved(
						[&territories](CigResult<SEtcdConfigVersion, CigError>&& upsertResult)
						{
							if (upsertResult)
							{
								const SEtcdConfigVersion& ver = upsertResult.GetSuccess();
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
									upsertResult.GetError());
							}
						});
					handle.Wait(__FUNCTION__);
				}
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Default Config Error",
					"Config '$$' (Version $$) failed to load!",
					cigTraceFld_text<cigTraceFldDef_Id>(nullptr, territories.id.c_str()),
					cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(territories.version).c_str()));
			}
		}
	}

	pConfigService->WatchConfig(
		"network",
		"territories",
		true,
		[this](const SEtcdConfig& updatedConfig)
		{
			if (LoadTerritoryConfiguration(updatedConfig.value.c_str(), updatedConfig.id.c_str()))
			{
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Config Updated",
					"Config '$$' (Version $$) loaded. $$ territory groups and $$ streaming groups",
					cigTraceFld_text<cigTraceFldDef_Id>(nullptr, updatedConfig.id.c_str()),
					cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(updatedConfig.version).c_str()),
					m_currentConfig.m_territoryGroups.size(),
					m_currentConfig.m_streamingGroups.size());

				if (m_territoryMode == ETerritoryMode::ConfigurationFile)
				{
					CNetwork::Get()->GetReplicationLayer()->GetReplicationModel()->m_functorQueue.Push([this]()
					{
						SetupTerritoriesByConfigurationFileStart();
					});
				}
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(173), static_cast<ETraceTag>(21) },
					"Territory Config Error",
					"Config '$$' (Version $$) failed to load!",
					cigTraceFld_text<cigTraceFldDef_Id>(nullptr, updatedConfig.id.c_str()),
					cigTraceFld_text<cigTraceFldDef_VersionString>(nullptr, std::to_string(updatedConfig.version).c_str()));
			}
		},
		territories.versionName);

	m_bConfigInitialized = true;
}

void CTerritoryManagerLegacy::NetDumpTerritories()
{
	std::unordered_multimap<EntityId, EntityId> territoriesBySolarSystem;
	for (const std::pair<const EntityId, STerritory>& entry : m_territories)
	{
		const EntityId solarSystemId = FindTerritorySolarSystem(entry.first);
		territoriesBySolarSystem.emplace(solarSystemId, entry.first);
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpTerritories] Start");
	CryLogAlways("==========================================================================");
	CryLogAlways("Territories [%zu entries]", m_territories.size());
	CryLogAlways("==========================================================================");

	for (std::unordered_multimap<EntityId, EntityId>::const_iterator it = territoriesBySolarSystem.begin(); it != territoriesBySolarSystem.end();)
	{
		const EntityId solarSystemId = it->first;
		CryLogAlwaysMultiline("\nSolar System: %llu", static_cast<unsigned long long>(solarSystemId.GetValue()));

		while (it != territoriesBySolarSystem.end() && it->first == solarSystemId)
		{
			const EntityId territoryId = it->second;
			const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(territoryId);
			const STerritory& territory = m_territories[territoryId];
			const std::shared_ptr<IReplicationView> pView = territory.m_pWeakServerView.lock();

			const char* szName = "<Missing Name>";
			cig::phmap_adapter::node_hash_map<EntityId, CryStringT<char>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator nameIt = m_territoryNames.find(territoryId);
			if (nameIt != m_territoryNames.end())
			{
				szName = nameIt->second.c_str();
			}
			else if (pRepEnt.IsValid())
			{
				if (const char* szEntName = pRepEnt->GetName())
				{
					szName = szEntName;
				}
				else
				{
					szName = "<Entity Not Spawned>";
				}
			}

			const char* szClass = "<Missing Class>";
			if (pRepEnt.IsValid() && pRepEnt->GetClassName() != nullptr)
			{
				szClass = pRepEnt->GetClassName();
			}

			CryStringT<char> authorityStr("<not assigned>");
			if (pView != nullptr)
			{
				const CryFixedStringT<37> nodeIdStr = CryGUID::Destruct(pView->GetRemoteNetworkNodeId());
				authorityStr.Format("<connId: %u nodeId: %s>", pView->GetConnectionId().GetIndex(), nodeIdStr.c_str());
			}

			CryLogAlways("  %llu [%s] [%s]", static_cast<unsigned long long>(territoryId.GetValue()), szName, szClass);
			CryLogAlways("    Weight: %f", static_cast<double>(m_territoryWeights[territoryId]));
			CryLogAlways("    Authority: %s", authorityStr.c_str());

			++it;
		}
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("Groups (Mesh Workers) [%zu entries]", m_territoryGroups.size());
	CryLogAlways("==========================================================================");

	for (const STerritoryGroup& group : m_territoryGroups)
	{
		CryStringT<char> workerStr("<not assigned>");
		if (std::shared_ptr<IReplicationView> pView = group.m_pServerView.lock())
		{
			const CryFixedStringT<37> nodeIdStr = CryGUID::Destruct(pView->GetRemoteNetworkNodeId());
			workerStr.Format("<connId: %u nodeId: %s>", pView->GetConnectionId().GetIndex(), nodeIdStr.c_str());
		}

		CryLogAlwaysMultiline("\nMesh Worker: %s", workerStr.c_str());
		CryLogAlways("  Solar Systems: %llu", static_cast<unsigned long long>(group.m_solarSystemRoot.GetValue()));
		CryLogAlways("  Total Weight: %f", static_cast<double>(group.m_totalWeight));
		CryLogAlways("  Territories:");

		for (const EntityId territoryId : group.m_territories)
		{
			const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(territoryId);
			const char* szName = "<Missing Name>";
			cig::phmap_adapter::node_hash_map<EntityId, CryStringT<char>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator nameIt = m_territoryNames.find(territoryId);
			if (nameIt != m_territoryNames.end())
			{
				szName = nameIt->second.c_str();
			}
			else if (pRepEnt.IsValid())
			{
				if (const char* szEntName = pRepEnt->GetName())
				{
					szName = szEntName;
				}
				else
				{
					szName = "<Entity Not Spawned>";
				}
			}

			const char* szClass = "<Missing Class>";
			if (pRepEnt.IsValid() && pRepEnt->GetClassName() != nullptr)
			{
				szClass = pRepEnt->GetClassName();
			}

			CryLogAlways("    %llu: <weight: %f> [%s] [%s]", static_cast<unsigned long long>(territoryId.GetValue()), static_cast<double>(m_territoryWeights[territoryId]), szName, szClass);
		}
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpTerritories] End");
	CryLogAlways("==========================================================================");
}

void CTerritoryManagerLegacy::NetDumpCurrentTerritory(EntityId entityId)
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpCurrentTerritory] Start");
	CryLogAlways("==========================================================================");

	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = m_pModel->ExternalGetReplicatedEntity(entityId);
	if (pRepEnt.IsValid())
	{
		const EntityId territoryId = FindTerritoryFromEntity(pRepEnt);
		if (territoryId != INVALID_ENTITYID)
		{
			const CigPODWeakPtr<const CReplicatedEntity> pTerritoryRepEnt = m_pModel->ExternalGetReplicatedEntity(territoryId);
			const STerritory& territory = m_territories[territoryId];
			const std::shared_ptr<IReplicationView> pView = territory.m_pWeakServerView.lock();

			const char* szName = "<Missing Name>";
			cig::phmap_adapter::node_hash_map<EntityId, CryStringT<char>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator nameIt = m_territoryNames.find(territoryId);
			if (nameIt != m_territoryNames.end())
			{
				szName = nameIt->second.c_str();
			}
			else if (pTerritoryRepEnt.IsValid())
			{
				if (const char* szEntName = pTerritoryRepEnt->GetName())
				{
					szName = szEntName;
				}
			}

			const char* szClass = "<Missing Class>";
			if (pTerritoryRepEnt.IsValid() && pTerritoryRepEnt->GetClassName() != nullptr)
			{
				szClass = pTerritoryRepEnt->GetClassName();
			}

			CryStringT<char> authorityStr("<not assigned>");
			if (pView != nullptr)
			{
				const CryFixedStringT<37> nodeIdStr = CryGUID::Destruct(pView->GetRemoteNetworkNodeId());
				authorityStr.Format("<connId: %u nodeId: %s>", pView->GetConnectionId().GetIndex(), nodeIdStr.c_str());
			}

			CryLogAlways("%llu", static_cast<unsigned long long>(territoryId.GetValue()));
			CryLogAlways("  Name & Class: %s [%s]", szName, szClass);
			CryLogAlways("  Weight: %f", static_cast<double>(m_territoryWeights[territoryId]));
			CryLogAlways("  Authority: %s", authorityStr.c_str());
			CryLogAlways("==========================================================================");
			CryLogAlways("[NetDumpCurrentTerritory] End");
			CryLogAlways("==========================================================================");
			return;
		}
	}

	CryLogAlways("Territory not found");
}

CFuture<CigOptionalErrorResult<CigError>> CTerritoryManagerLegacy::NetDumpCurrentConfigurationToFile()
{
	const CTimeValue posixLocal = gEnv->pSystem->GetITimer()->GetPosixLocal();
	const CryStringT<char> timeStr = posixLocal.Stringify();
	CryStackStringT<char, 512> fileName;
	fileName.Format(
		"territories_%u_%zu_%zu_%s.json",
		static_cast<unsigned int>(m_territoryMode),
		m_territories.size(),
		m_territoryGroups.size(),
		timeStr.c_str());

	return WriteCurrentTerritoryConfigurationFile(fileName.c_str());
}
