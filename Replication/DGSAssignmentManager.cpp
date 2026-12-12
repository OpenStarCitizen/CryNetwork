#include "StdAfx.h"
#include "Replication/DGSAssignmentManager.h"

#include <utility>
#include <CigAssert.h>
#include <CigFixedSizeFunction.h>
#include <CigTrace.h>
#include <ISystem.h>
#include <Profiling/CigProfile.Collecting.h>
#include "Network.h"
#include "Replication/DGSManager.h"
#include "Replication/IReplicationView.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"
#include "Replication/TerritoryManager.h"

CDGSAssignmentManagerConfig::CDGSAssignmentManagerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "dgs_assignment_manager", "DGS Assignment Manager settings")
	, track_dgs_assignments(this, "track_dgs_assignments", 0)
	, streaming_group_load_cost_biasing(this, "streaming_group_load_cost_biasing", 0.001f)
{
}

StartupConfig::SAutoRegisterConfig<CDGSAssignmentManagerConfig> g_AutoRegConfigCDGSAssignmentManagerConfig;

std::weak_ptr<IReplicationView> CDGSAssignmentManager::GetBestAuthorityOnFullyStreamedIn(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	std::shared_ptr<IReplicationView> pRequestingView)
{
	CIG_PROFILE_FUNCTION(ePS_Network);
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::Get()->GetThreadId());

	if (pRequestingView == nullptr || !pRepEnt.IsValid())
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (!pRepEnt->IsAuthorityRoot())
	{
		return pRepEnt->GetParent()->GetAuthoritativeHost();
	}

	if ((pRepEnt->GetFlags() & 0x2000) != 0 && !CNetwork::Get()->AllowAuthoritativeUnstreamables())
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (m_pTerritoryManager != nullptr && !pRepEnt->IsUnstreamable())
	{
		const uint16_t territoryIndex = m_pTerritoryManager->FindTerritoryOfEntity(pRepEnt);
		if (territoryIndex < 0xFFFE)
		{
			return m_pTerritoryManager->GetGoverningViewOfTerritory(territoryIndex);
		}
	}

	if (std::shared_ptr<IReplicationView> pCurrentAuthority = pRepEnt->GetAuthoritativeHost().lock())
	{
		if (!pCurrentAuthority->IsDying() && pRepEnt->TestFullyBoundToServerView(pCurrentAuthority->GetConnectionId()))
		{
			return pCurrentAuthority;
		}
	}

	return pRequestingView;
}

std::weak_ptr<IReplicationView> CDGSAssignmentManager::GetBestAuthorityOnParentChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::Get()->GetThreadId());

	if (!pRepEnt->IsAuthorityRoot())
	{
		return pRepEnt->GetParent()->GetAuthoritativeHost();
	}

	if (m_pTerritoryManager != nullptr)
	{
		const uint16_t territoryIndex = m_pTerritoryManager->FindTerritoryOfEntity(pRepEnt);
		if (std::shared_ptr<IReplicationView> pGoverningView = m_pTerritoryManager->GetGoverningViewOfTerritory(territoryIndex).lock())
		{
			if (pRepEnt->TestFullyBoundToServerView(pGoverningView->GetConnectionId()))
			{
				return pGoverningView;
			}
		}
	}

	if (std::shared_ptr<IReplicationView> pCurrentAuthority = pRepEnt->GetAuthoritativeHost().lock())
	{
		if (pRepEnt->TestFullyBoundToServerView(pCurrentAuthority->GetConnectionId()))
		{
			return pCurrentAuthority;
		}
	}

	return std::weak_ptr<IReplicationView>();
}

void CDGSAssignmentManager::ProcessStarHashResult(
	const CCigBitSet<1024>& serverConnectionsBitSet,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	CCigBitSet<1024>& desiredViewsBitSet)
{
	CIG_PROFILE_FUNCTION(ePS_Network);

	if (std::shared_ptr<IReplicationView> pAuthority = pRepEnt->GetAuthoritativeHost().lock())
	{
		desiredViewsBitSet.Set(pAuthority->GetConnectionId().GetIndex());
	}

	if (m_pTerritoryManager != nullptr)
	{
		const uint16_t territoryIndex = m_pTerritoryManager->FindTerritoryOfEntity(pRepEnt);
		if (territoryIndex < 0xFFFE)
		{
			const CCigBitSet<1024>* replicas = pRepEnt->GetFullyBoundServerViews();
			if (std::shared_ptr<IReplicationView> view = m_pTerritoryManager->RequestGoverningView(territoryIndex, replicas).lock())
			{
				desiredViewsBitSet.Set(view->GetConnectionId().GetIndex());
			}
			return;
		}
	}

	const CCigBitSet<1024> existingServers = serverConnectionsBitSet & desiredViewsBitSet;
	if (existingServers.None())
	{
		const CCigBitSet<1024>* pFullyBoundServerViews = pRepEnt->GetFullyBoundServerViews();
		if (pFullyBoundServerViews != nullptr && pFullyBoundServerViews->Any())
		{
			desiredViewsBitSet |= *pFullyBoundServerViews;
			return;
		}

		m_dgsManager->AssertPhase(CDGSManager::EDGSPhase::Assignment);
		const float streamingBias = m_config->streaming_group_load_cost_biasing.m_value;
		if (std::shared_ptr<IReplicationView> pBestServer = m_dgsManager->GetBestDGSInternal(0.0f, streamingBias).lock())
		{
			const unsigned int connIndex = pBestServer->GetConnectionId().GetIndex();
			if (m_config->track_dgs_assignments.m_value >= 1)
			{
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
					"Streaming Group Server Assignment",
					"Server connection name: $$ index: $$ EntityInfo:entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
					STraceScope::GetTraceId(),
					pBestServer->GetProcessName(),
					connIndex,
					pRepEnt->GetEntityId(),
					pRepEnt->GetLookupId().m_index,
					pRepEnt->GetLookupId().m_salt,
					pRepEnt->GetEntityClassName(),
					pRepEnt->GetEntityClassCRC());
			}
			desiredViewsBitSet.Set(connIndex);
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
				"Server Assignment Failed",
				"The DGS manager was unable to find a new server for the streaming group root:entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetLookupId().m_index,
				pRepEnt->GetLookupId().m_salt,
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC());
		}
	}
}

std::weak_ptr<IReplicationView> CDGSAssignmentManager::GetBestAuthorityOnQueuedAuthorityChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (!pRepEnt->IsAuthorityRoot())
	{
		return pRepEnt->GetParent()->GetAuthoritativeHost();
	}

	const CCigBitSet<1024>* pFullyBoundServerViews = pRepEnt->GetFullyBoundServerViews();
	const std::shared_ptr<IReplicationView> pBestServer =
		m_dgsManager->GetBestDGS(*pFullyBoundServerViews, CDGSManager::EDGSFilter::ExcludeDrain).lock();
	return GetBestAuthorityOnFullyStreamedIn(pRepEnt, pBestServer);
}
