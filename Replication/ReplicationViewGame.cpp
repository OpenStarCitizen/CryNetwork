#include "StdAfx.h"
#include "ReplicationViewGame.h"

#include <utility>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/CET_ReplicationView.h"
#include "Replication/ContextEstablisher.h"
#include "Replication/GameContextProxy.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityView.h"

namespace
{
	const unsigned int g_gameReplicatedViewEvents[eCVS_NUM_STATES] =
	{
		0,
		0,
		0,
		0,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		0
	};
}

std::shared_ptr<CReplicationViewGame> CReplicationViewGame::Create(IReplicationModel* pReplicationModel, bool bBindAllEntities)
{
	std::shared_ptr<CReplicationViewGame> pView(new CReplicationViewGame(pReplicationModel, bBindAllEntities), &CReplicationView::ReplicationViewDeleter);
	pReplicationModel->ChangeSubscription(pView, pView->GetReplicationViewEvents(pView->GetLocalState()));
	return pView;
}

CReplicationViewGame::CReplicationViewGame(IReplicationModel* pReplicationModel, bool bBindAllEntities)
	: CReplicationView(CryStringT<char>("Game"), pReplicationModel, SConnectionId::LocalGameConnectionId())
	, m_bindAllEntities(bBindAllEntities)
{
	const char* pszSessionGuid = gEnv->pSystem->GetLocalSession();
	m_pEstablisher = std::make_unique<CContextEstablisher>(CryStringT<char>(m_name), pszSessionGuid);
	AddBindRootUnstreamables(m_pEstablisher.get(), this, false);
	AddBindSolarSystemRoot(m_pEstablisher.get(), this, false);
	AddBindSolarSystemUnstreamables(m_pEstablisher.get(), this, false);
	if (m_bindAllEntities)
	{
		AddBindAllStreamableEntities(m_pEstablisher.get(), this, false);
	}
	else
	{
		AddBindAlwaysStreamedInEntities(m_pEstablisher.get(), this, false);
	}
	AddViewChangeStates(m_pEstablisher.get(), this);
}

unsigned int CReplicationViewGame::GetReplicationViewEvents(EContextViewState state) const
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	unsigned int events = g_gameReplicatedViewEvents[state];
	if (m_bindAllEntities && (events & eRVE_StreamableBinds) != 0)
	{
		events |= eRVE_NoBindCulling;
	}
	return events;
}

unsigned int CReplicationViewGame::GetReplicationViewEvents() const
{
	return GetReplicationViewEvents(m_localState);
}

SNetworkNodeId CReplicationViewGame::GetRemoteNetworkNodeId() const
{
	return CNetwork::Get()->GetNetworkNodeId();
}

EntityId CReplicationViewGame::GetClientPlayerEntityId() const
{
	return CNetwork::Get()->GetLocalClientPlayerId();
}

bool CReplicationViewGame::Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (IsDying() || batches.empty())
	{
		return false;
	}

	CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy();
	if (pGameContextProxy == nullptr)
	{
		return false;
	}

	const EHostType localHostType = m_pReplicationModel->GetLocalHostType();
	const EntityId localClientPlayerId = CNetwork::Get()->GetLocalClientPlayerId();

	std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> boundBatches;
	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> boundEntities;

	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& span : batches)
	{
		if (span.empty())
		{
			continue;
		}

		const size_t startOffset = boundEntities.size();
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : span)
		{
			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = CreateEntityView(pRepEnt);
			if (pRepEntView.IsValid())
			{
				pRepEntView->SetBindState(CReplicatedEntityView::EBindState::Bound);

				if (pRepEnt->IsPlayer() && (localHostType == EHostType::GameServer || pRepEntView->GetEntityId() == localClientPlayerId))
				{
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
						"GameView Bind Player",
						"GameView enabled player  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
						cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClass()->GetName()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt->GetEntityClassCRC()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(pRepEnt->GetAttachmentType())),
						cigTraceFld_uint("Flags", static_cast<unsigned int>(pRepEnt->GetFlags())),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetParentEntity().IsValid() ? pRepEnt->GetParentEntity()->GetEntityId() : pRepEnt->GetParentEntityId()));
				}

				boundEntities.push_back(pRepEnt);
			}
		}

		if (boundEntities.size() > startOffset)
		{
			boundBatches.push_back(eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(&boundEntities[startOffset], boundEntities.size() - startOffset));
		}
	}

	if (!boundBatches.empty())
	{
		const unsigned int batchId = pGameContextProxy->BindReplicationGroups(boundBatches, localHostType == EHostType::Replicant);
		return batchId != 0;
	}

	return true;
}

bool CReplicationViewGame::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	for (TRepEntViewPtrList::const_iterator it = m_repEntViewPtrList.begin(); it != m_repEntViewPtrList.end(); ++it)
	{
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = it->second;
		if (pRepEntView.IsValid() && pRepEntView->GetBindState() == CReplicatedEntityView::EBindState::Binding)
		{
			pRepEntView->SetBindState(CReplicatedEntityView::EBindState::Bound);
		}
	}

	return true;
}

bool CReplicationViewGame::Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (batches.empty())
	{
		return false;
	}

	CGameContextProxy* pGameContextProxy = (m_pReplicationModel != nullptr) ? m_pReplicationModel->GetGameContextProxy() : nullptr;
	if (pGameContextProxy != nullptr)
	{
		const EHostType localHostType = m_pReplicationModel->GetLocalHostType();
		pGameContextProxy->UnbindReplicationGroups(batches, localHostType == EHostType::Replicant);
	}

	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& span : batches)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : span)
		{
			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt);
			if (pRepEntView.IsValid())
			{
				DestroyEntityView(pRepEntView);
			}
		}
	}

	return true;
}

void CReplicationViewGame::Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest)
{
	Bury(pRootRepEnt, destroyEntities);
}

void CReplicationViewGame::Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities)
{
	std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> batches;
	batches.push_back(destroyEntities);
	Unbind(batches);
}

void CReplicationViewGame::SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities, bool bHasAuthority)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy();
	if (pGameContextProxy == nullptr)
	{
		return;
	}

	const EHostType localHostType = m_pReplicationModel->GetLocalHostType();
	pGameContextProxy->ChangeAuthorityReplicationGroups(replicatedEntities, bHasAuthority, localHostType == EHostType::Replicant);

	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : replicatedEntities)
	{
		std::vector<uint16_t, TempAllocator<uint16_t>> defaultTokens = pRepEnt->GetDefaultOwnedTokens();
		for (uint16_t tokenId : defaultTokens)
		{
			STokenEventParams params;
			params.tokenId = tokenId;
			params.eventType = bHasAuthority ? ETokenEventType::Acquired : ETokenEventType::Released;
			pGameContextProxy->OnTokenEvent(
				SConnectionId::LocalGameConnectionId().GetIndex(),
				pRepEnt->GetEntityId(),
				pRepEnt->GetNetworkComponentPtr(),
				params);
		}
	}
}

void CReplicationViewGame::SendGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromEntityId, CBitStream& stream)
{
	CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy();
	if (pGameContextProxy != nullptr)
	{
		SNetSenderInfo senderInfo;
		senderInfo.networkNodeId = fromNodeId;
		senderInfo.entityId = fromEntityId;
		pGameContextProxy->RecvGameNetMsg(senderInfo, stream);
	}
}

void CReplicationViewGame::SendGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CBitStream& stream)
{
	CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy();
	if (pGameContextProxy != nullptr)
	{
		SNetSenderInfo senderInfo;
		senderInfo.networkNodeId = fromNodeId;
		senderInfo.entityId = CNetwork::Get()->GetLocalClientPlayerId();
		pGameContextProxy->RecvGameNetMsg(senderInfo, stream);
	}
}

void CReplicationViewGame::SendGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CBitStream& stream)
{
	SendGameNetMsgToClient(fromNodeId, stream);
}

void CReplicationViewGame::SendTokenEvent(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenEventParams& eventParams)
{
	CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy();
	if (pGameContextProxy != nullptr)
	{
		pGameContextProxy->OnTokenEvent(
			GetConnectionId().GetIndex(),
			pRepEnt->GetEntityId(),
			pRepEnt->GetNetworkComponentPtr(),
			eventParams);
	}
}

void CReplicationViewGame::SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble)
{
	m_ownedBubbleIds.insert(bubble.m_uuid);
}

void CReplicationViewGame::SendStreamingBubbleRemove(const CryGUID& bubbleId)
{
	eastl::vector_set<CryGUID, cig::less<CryGUID>, eastl::allocator, eastl::vector<CryGUID, eastl::allocator>>::iterator it = m_ownedBubbleIds.find(bubbleId);
	if (it != m_ownedBubbleIds.end())
	{
		m_ownedBubbleIds.erase(it);
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Streaming bubble id not found in m_ownedBubbleIds");
	}
}

void CReplicationViewGame::SendTeleportCompleteNotification(SEntityTeleportResult&& result)
{
	CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy();
	if (pGameContextProxy != nullptr)
	{
		pGameContextProxy->OnTeleportComplete(std::move(result));
	}
}
