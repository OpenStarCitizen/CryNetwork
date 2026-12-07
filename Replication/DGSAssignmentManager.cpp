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
	, territory_load_cost_biasing(this, "territory_load_cost_biasing", 0.91f)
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

	if ((pRepEnt->GetParentAttachId() != 1186995890u || (pRepEnt->GetFlags() & 0x1800) != 0x1000) &&
		(pRepEnt->GetModifiers() & 0x800) == 0)
	{
		return pRepEnt->GetParent()->GetAuthoritativeHost();
	}

	if ((pRepEnt->GetFlags() & 0x2000) != 0 && !CNetwork::Get()->AllowAuthoritativeUnstreamables())
	{
		return std::weak_ptr<IReplicationView>();
	}

	if (m_pTerritoryManager != nullptr && (pRepEnt->GetFlags() & 0x2000) == 0)
	{
		const uint16_t territoryIndex = m_pTerritoryManager->FindTerritoryOfEntity(pRepEnt);
		if (territoryIndex != 0xFFFF)
		{
			std::weak_ptr<IReplicationView> pCurrentGoverningView = m_pTerritoryManager->GetGoverningViewOfTerritory(territoryIndex);
			if (pCurrentGoverningView.expired())
			{
				const CTerritoryManager::SViewAssignmentResult assignmentResult =
					m_pTerritoryManager->TrySetAndGetGoverningViewOfTerritory(territoryIndex, pRequestingView);
				if (assignmentResult.m_success)
				{
					if (std::shared_ptr<IReplicationView> pGoverningView = assignmentResult.m_pGoverningView.lock())
					{
						const SConnectionId connId = pGoverningView->GetConnectionId();
						m_dgsManager->AssertPhase(CDGSManager::EDGSPhase::Assignment);
						const uint16_t dgsIndex = m_dgsManager->GetIndexForConnection(connId.GetIndex());
						if (dgsIndex != CDGSManager::INVALID_INDEX)
						{
							m_dgsManager->UpdateEstimatedBias(dgsIndex, m_config->territory_load_cost_biasing.m_value, true);
						}

						if (m_config->track_dgs_assignments.m_value >= 1)
						{
							cigTrace(
								static_cast<ESeverity>(5),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
								"Territory Server Assignment (GetBestAuthorityOnFullyStreamedIn)",
								"Server connection name: $$ index: $$ entity that assigned the governing server view:entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
								STraceScope::GetTraceId(),
								pGoverningView->GetProcessName(),
								connId.GetIndex(),
								pRepEnt->GetEntityId(),
								pRepEnt->GetLookupId().m_index,
								pRepEnt->GetLookupId().m_salt,
								pRepEnt->GetEntityClassName(),
								pRepEnt->GetEntityClassCRC());
						}
					}
				}
				return assignmentResult.m_pGoverningView;
			}
			return pCurrentGoverningView;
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

	if ((pRepEnt->GetParentAttachId() != 1186995890u || (pRepEnt->GetFlags() & 0x1800) != 0x1000) &&
		(pRepEnt->GetModifiers() & 0x800) == 0)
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
		if (territoryIndex != 0xFFFF)
		{
			if (std::shared_ptr<IReplicationView> pGoverningView = m_pTerritoryManager->GetGoverningViewOfTerritory(territoryIndex).lock())
			{
				m_pTerritoryManager->SetTerritoryInUse(territoryIndex);
				desiredViewsBitSet.Set(pGoverningView->GetConnectionId().GetIndex());
				return;
			}

			CigFixedSizeFunction<8, 0, std::weak_ptr<IReplicationView>()> governingViewFunctor = [this]() -> std::weak_ptr<IReplicationView>
			{
				m_dgsManager->AssertPhase(CDGSManager::EDGSPhase::Assignment);
				return m_dgsManager->GetBestDGSInternal(m_config->territory_load_cost_biasing.m_value);
			};

			const CTerritoryManager::SViewAssignmentResult assignmentResult =
				m_pTerritoryManager->TrySetAndGetGoverningViewOfTerritory(territoryIndex, governingViewFunctor);
			if (std::shared_ptr<IReplicationView> pNewGoverningView = assignmentResult.m_pGoverningView.lock())
			{
				const unsigned int connIndex = pNewGoverningView->GetConnectionId().GetIndex();
				if (assignmentResult.m_success && m_config->track_dgs_assignments.m_value >= 1)
				{
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
						"Territory Server Assignment",
						"Server connection name: $$ index: $$ entity that assigned the governing server view:entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
						STraceScope::GetTraceId(),
						pNewGoverningView->GetProcessName(),
						connIndex,
						pRepEnt->GetEntityId(),
						pRepEnt->GetLookupId().m_index,
						pRepEnt->GetLookupId().m_salt,
						pRepEnt->GetEntityClassName(),
						pRepEnt->GetEntityClassCRC());
				}
				m_pTerritoryManager->SetTerritoryInUse(territoryIndex);
				desiredViewsBitSet.Set(connIndex);
				return;
			}

			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
				"Server Assignment Failed (Static Meshing)",
				"The DGS manager was unable to find a new governing view for the territory:entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				STraceScope::GetTraceId(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetLookupId().m_index,
				pRepEnt->GetLookupId().m_salt,
				pRepEnt->GetEntityClassName(),
				pRepEnt->GetEntityClassCRC());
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
		if (std::shared_ptr<IReplicationView> pBestServer = m_dgsManager->GetBestDGSInternal(0.0f).lock())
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
	if ((pRepEnt->GetParentAttachId() != 1186995890u || (pRepEnt->GetFlags() & 0x1800) != 0x1000) &&
		(pRepEnt->GetModifiers() & 0x800) == 0)
	{
		return pRepEnt->GetParent()->GetAuthoritativeHost();
	}

	const CCigBitSet<1024>* pFullyBoundServerViews = pRepEnt->GetFullyBoundServerViews();
	const std::shared_ptr<IReplicationView> pBestServer =
		m_dgsManager->GetBestDGS(*pFullyBoundServerViews, CDGSManager::EDGSFilter::ExcludeDrain).lock();
	return GetBestAuthorityOnFullyStreamedIn(pRepEnt, pBestServer);
}
