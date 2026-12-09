#include "StdAfx.h"
#include "Replication/StreamingBubbleManager.h"

#include <utility>
#include <CigTrace.h>
#include <ICigStartupConfig.h>
#include <ISystem.h>
#include <Profiling/CigProfile.Collecting.h>
#include <TempAllocator.h>
#include "Network.h"
#include "Replication/IReplicationView.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"
#include "Replication/Services/StarHashService.h"

void CStreamingBubbleManager::ReadUpdateBubblesFromGame()
{
	CRY_ASSERT(cigIsMainThread());
	CIG_PROFILE_FUNCTION(ePS_Network);

	std::vector<SActiveStreamingBubble, TempAllocator<SActiveStreamingBubble>> activeBubbles;
	gEnv->pEntitySystem->GetStreamingManager()->GetActiveStreamingBubbles(activeBubbles);

	for (SActiveStreamingBubble& bubble : activeBubbles)
	{
		eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>>::iterator it = m_streamingBubbles.find(bubble.m_uuid);
		if (it != m_streamingBubbles.end())
		{
			const SCachedStreamingBubble& cachedBubble = it->second;
			if (bubble.m_parentEntityId != cachedBubble.m_parentEntityId ||
				bubble.m_parentOffset.x != cachedBubble.m_parentOffset.x ||
				bubble.m_parentOffset.y != cachedBubble.m_parentOffset.y ||
				bubble.m_parentOffset.z != cachedBubble.m_parentOffset.z ||
				bubble.m_fSphereRadius != cachedBubble.m_fSphereRadius ||
				bubble.m_ownerType != cachedBubble.m_ownerType)
			{
				m_pReplicationModel->SendStreamingBubbleUpdate(bubble, m_pReplicationModel->m_subscriptionsForServersBitSet);
				m_pReplicationModel->RecvBubbleUpdate(std::move(bubble));
			}
		}
	}
}

void CStreamingBubbleManager::CreateStreamingBubble(SActiveStreamingBubble&& bubble, std::weak_ptr<IReplicationView> pViewWeak)
{
	SCachedStreamingBubble cachedBubble;
	static_cast<SActiveStreamingBubble&>(cachedBubble) = bubble;
	cachedBubble.m_creatorView = pViewWeak;
	cachedBubble.m_lastInstanceMismatchId = INVALID_ENTITYID;

	if (m_hasStarHash)
	{
		cachedBubble.m_pTargetReplicatedEntity = m_pReplicationModel->ExternalGetReplicatedEntity(cachedBubble.m_parentEntityId);
		if (cachedBubble.m_lifetime == EEntityUpdateBubbleLifetime::EntityLifetime)
		{
			if (!CheckAndTrackNewEntityLifetimeBubble(cachedBubble, pViewWeak))
			{
				return;
			}
		}
	}

	if (!gEnv->IsEditor() && cachedBubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned)
	{
		const CReplicationModel::SSubscription* pSubscription = m_pReplicationModel->GetSubscriptionByPlayerEntityId(cachedBubble.m_playerOwnerId);
		if (pSubscription != nullptr)
		{
			cachedBubble.m_playerOwnerView = pSubscription->pListener;
		}
	}

	if (!cachedBubble.m_updateBubbleManagedLocally && cachedBubble.m_mode == EEntityUpdateBubbleMode::Active)
	{
		if (m_pReplicationModel->GetLocalHostType() == EHostType::Replicant && cachedBubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned)
		{
			CCigBitSet<1024> viewsToSendTo;
			if (std::shared_ptr<IReplicationView> pOwnerView = cachedBubble.m_playerOwnerView.lock())
			{
				viewsToSendTo.Set(pOwnerView->GetConnectionId().GetIndex());
			}
			viewsToSendTo |= m_pReplicationModel->GetInterestedServerConnectionsForEntity(cachedBubble.m_pTargetReplicatedEntity, EContextViewState::eCVS_Initial);
			if (viewsToSendTo.Any())
			{
				m_pReplicationModel->SendUpdateBubbleCreate(cachedBubble, viewsToSendTo);
				cachedBubble.m_interestedViews |= viewsToSendTo;
			}

			if (std::shared_ptr<IReplicationView> pCreatorView = pViewWeak.lock())
			{
				cachedBubble.m_interestedViews.Set(pCreatorView->GetConnectionId().GetIndex());
			}
		}

		if (gEnv->pEntitySystem != nullptr)
		{
			m_trackedBubbleChanges.Push([this, cachedBubble]()
			{
				if (gEnv->pEntitySystem != nullptr)
				{
					IEntityStreamingManager* pStreamingManager = gEnv->pEntitySystem->GetStreamingManager();
					if (pStreamingManager != nullptr)
					{
						m_trackedEntitySystemBubbles.emplace(cachedBubble.m_uuid, pStreamingManager->CreateStreamingBubble(cachedBubble));
					}
				}
			});
		}
	}

	if (std::shared_ptr<IReplicationView> pCreatorView = pViewWeak.lock())
	{
		if (pCreatorView->GetRemoteHostType() == EHostType::GameClient || (!gEnv->IsEditor() && gEnv->IsClient()))
		{
			m_playerPrimaryBubbleMap.try_emplace(pCreatorView->GetClientPlayerEntityId(), cachedBubble.m_uuid);
		}
	}

	const CryGUID bubbleId = cachedBubble.m_uuid;
	const EntityId targetEntityId = cachedBubble.m_parentEntityId;
	const EntityId ownerId = cachedBubble.m_playerOwnerId;
	const EEntityUpdateBubbleMode mode = cachedBubble.m_mode;
	const EEntityUpdateBubbleLifetime lifetime = cachedBubble.m_lifetime;
	const CigPODWeakPtr<const CReplicatedEntity> pTargetRepEnt = cachedBubble.m_pTargetReplicatedEntity;
	const char* sEntityClassName = pTargetRepEnt.IsValid() ? pTargetRepEnt->GetEntityClassName() : "";

	const std::pair<eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>>::iterator, bool> insertResult =
		m_streamingBubbles.emplace(cachedBubble.m_uuid, std::move(cachedBubble));
	if (!insertResult.second)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Duplicate Bubble (Create)",
			"Received a create for a bubble that is already registered. BubbleId[$$] TargetEntityId[$$] TargetEntityClass[$$] OwnerId[$$] Mode[$$] Type[$$]",
			STraceScope::GetTraceId(),
			bubbleId,
			targetEntityId,
			sEntityClassName,
			ownerId,
			static_cast<uint32_t>(mode),
			static_cast<uint32_t>(lifetime));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Streaming Bubble (Create)",
			"Streaming Bubble created. BubbleId[$$] TargetEntityId[$$] TargetEntityClass[$$] OwnerId[$$] Mode[$$] Type[$$]",
			STraceScope::GetTraceId(),
			bubbleId,
			targetEntityId,
			sEntityClassName,
			ownerId,
			static_cast<uint32_t>(mode),
			static_cast<uint32_t>(lifetime));
	}
}

bool CStreamingBubbleManager::CheckAndTrackNewEntityLifetimeBubble(const SCachedStreamingBubble& bubble, std::weak_ptr<IReplicationView> pViewWeak)
{
	if (!bubble.m_pTargetReplicatedEntity.IsValid())
	{
		const std::shared_ptr<IReplicationView> pView = pViewWeak.lock();
		const unsigned int viewIndex = (pView != nullptr) ? pView->GetConnectionId().GetIndex() : static_cast<unsigned int>(-1);
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Invalid Entity Lifetime Bubble",
			"The entity an entity lifetime bubble targets must exist before the request to create the bubble. Entity lifetime bubbles that do not have a valid entity will be removed automatically. BubbleId[$$] ViewIndex[$$]",
			STraceScope::GetTraceId(),
			bubble.m_uuid,
			viewIndex);
		return false;
	}

	if (m_entityToLifetimeBubbleId.find(bubble.m_parentEntityId) != m_entityToLifetimeBubbleId.end())
	{
		const std::shared_ptr<IReplicationView> pView = pViewWeak.lock();
		const unsigned int viewIndex = (pView != nullptr) ? pView->GetConnectionId().GetIndex() : static_cast<unsigned int>(-1);
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Duplicate Entity Lifetime Bubble",
			"Only one entity lifetime bubble can be assosicated with a given connection. BubbleId[$$] ViewIndex[$$]",
			STraceScope::GetTraceId(),
			bubble.m_uuid,
			viewIndex);
		return false;
	}

	m_entityToLifetimeBubbleId.emplace(bubble.m_parentEntityId, bubble.m_uuid);
	return true;
}

void CStreamingBubbleManager::UpdateStreamingBubble(SActiveStreamingBubble&& bubble)
{
	eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>>::iterator it = m_streamingBubbles.find(bubble.m_uuid);
	CRY_ASSERT_MESSAGE(it != m_streamingBubbles.end(), "Cannot update a bubble which does not exist");
	if (it != m_streamingBubbles.end())
	{
		it->second.m_parentOffset = bubble.m_parentOffset;
		it->second.m_fSphereRadius = bubble.m_fSphereRadius;

		if (it->second.m_parentEntityId != bubble.m_parentEntityId)
		{
			if (m_hasStarHash)
			{
				it->second.m_pTargetReplicatedEntity = m_pReplicationModel->ExternalGetReplicatedEntity(bubble.m_parentEntityId);
			}
			it->second.m_parentEntityId = bubble.m_parentEntityId;
		}

		if (it->second.m_ownerType != bubble.m_ownerType)
		{
			if (m_hasStarHash)
			{
				if (bubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned)
				{
					const CReplicationModel::SSubscription* pSubscription = m_pReplicationModel->GetSubscriptionByPlayerEntityId(bubble.m_playerOwnerId);
					if (pSubscription != nullptr)
					{
						it->second.m_playerOwnerView = pSubscription->pListener;
					}
					else
					{
						it->second.m_playerOwnerView.reset();
					}
				}
				else
				{
					it->second.m_playerOwnerView.reset();
				}
			}
			it->second.m_ownerType = bubble.m_ownerType;
		}
	}
}

void CStreamingBubbleManager::RemoveStreamingBubble(CryGUID bubbleId)
{
	m_trackedBubbleChanges.Push([this, bubbleId]()
	{
		m_trackedEntitySystemBubbles.erase(bubbleId);
	});

	eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>>::iterator it = m_streamingBubbles.find(bubbleId);
	if (it == m_streamingBubbles.end())
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Unknown Bubble (Remove)",
			"Received a removal for a bubble that is not currently registered. BubbleId[$$]",
			STraceScope::GetTraceId(),
			bubbleId);
	}
	else
	{
		if (it->second.m_playerOwnerId != INVALID_ENTITYID)
		{
			cig::phmap_adapter::node_hash_map<EntityId, CryGUID, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator primaryIt =
				m_playerPrimaryBubbleMap.find(it->second.m_playerOwnerId);
			if (primaryIt != m_playerPrimaryBubbleMap.end() && primaryIt->second == bubbleId)
			{
				m_playerPrimaryBubbleMap.erase(primaryIt);
			}
		}

		if (m_hasStarHash && m_pReplicationModel->GetLocalHostType() == EHostType::Replicant)
		{
			if (!it->second.m_updateBubbleManagedLocally && it->second.m_mode == EEntityUpdateBubbleMode::Active)
			{
				m_pReplicationModel->SendUpdateBubbleRemove(it->second, it->second.m_interestedViews);
			}

			if (it->second.m_lifetime == EEntityUpdateBubbleLifetime::EntityLifetime)
			{
				const size_t erased = m_entityToLifetimeBubbleId.erase(it->second.m_parentEntityId);
				CRY_ASSERT(erased);
			}
		}

		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Streaming Bubble (Remove)",
			"Removing streaming bubble. BubbleId[$$]",
			STraceScope::GetTraceId(),
			bubbleId);

		m_streamingBubbles.erase(it);
	}
}

void CStreamingBubbleManager::UpdateBindCulling(const CCigBitSet<1024>& allEntitiesBitSet, CStarHashService* pStarHashService)
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::Get()->GetThreadId());
	CRY_ASSERT_MESSAGE(pStarHashService, "The StarHashService must be valid to update bind culling");
	CIG_PROFILE_FUNCTION(ePS_Network);

	std::vector<SConnectionId, TempAllocator<SConnectionId>> arrBubbleConnectionIds;
	std::vector<SStarHashServiceQueryBubble, TempAllocator<SStarHashServiceQueryBubble>> arrBuildStarHashServiceQuery;
	CCigBitSet<1024> processingConnectionBitset;
	std::vector<CryGUID, TempAllocator<CryGUID>> arrEntityLifetimeBubblesToRemove;

	for (eastl::pair<CryGUID, SCachedStreamingBubble>& entry : m_streamingBubbles)
	{
		SCachedStreamingBubble& cachedBubble = entry.second;
		const eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> bubbleConnectionIds = GatherStreamingBubbleInterestedViews(cachedBubble);

		if (cachedBubble.m_parentEntityId != INVALID_ENTITYID)
		{
			if (!cachedBubble.m_pTargetReplicatedEntity.IsValid() || cachedBubble.m_pTargetReplicatedEntity->GetEntityId() != cachedBubble.m_parentEntityId)
			{
				cachedBubble.m_pTargetReplicatedEntity = m_pReplicationModel->ExternalGetReplicatedEntity(cachedBubble.m_parentEntityId);
			}

			if (!cachedBubble.m_pTargetReplicatedEntity.IsValid() &&
				cachedBubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned &&
				cachedBubble.m_lifetime == EEntityUpdateBubbleLifetime::EntityLifetime)
			{
				arrEntityLifetimeBubblesToRemove.push_back(cachedBubble.m_uuid);
				continue;
			}
		}

		if (cachedBubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned && cachedBubble.m_pTargetReplicatedEntity.IsValid())
		{
			const eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> updateBubbleInterestedViews = GatherUpdateBubbleInterestedViews(cachedBubble);
			ProcessUpdateBubbleInterestedViews(cachedBubble, updateBubbleInterestedViews);
		}

		const uint16_t rangeStart = static_cast<uint16_t>(arrBubbleConnectionIds.size());
		for (const SConnectionId& connId : bubbleConnectionIds)
		{
			if (connId != SConnectionId())
			{
				const CReplicationModel::SSubscription& subscription = m_pReplicationModel->m_subscriptionsArray[connId.GetIndex()];
				if (subscription.pListener != nullptr && subscription.pListener->GetConnectionId() == connId && (subscription.events & eRVE_RemoteMethodsAndTokens) != 0)
				{
					processingConnectionBitset.Set(connId.GetIndex());
					arrBubbleConnectionIds.push_back(connId);
				}
			}
		}
		const uint16_t rangeEnd = static_cast<uint16_t>(arrBubbleConnectionIds.size());
		if (rangeStart == rangeEnd)
		{
			continue;
		}

		QuatTd worldToSolarSystemTransform(IDENTITY);
		eastl::fixed_vector<CigPODWeakPtr<const CReplicatedEntity>, 4, true, eastl::allocator> visitedInstances;
		EntityId instanceEntityIds[2] = { cachedBubble.m_streamInInstanceEntityIds[0], cachedBubble.m_streamInInstanceEntityIds[1] };
		EntityId solarSystemRootId = INVALID_ENTITYID;
		bool skipBubble = false;

		if (cachedBubble.m_pTargetReplicatedEntity.IsValid())
		{
			CigPODWeakPtr<const CReplicatedEntity> pCurrent = cachedBubble.m_pTargetReplicatedEntity;
			while (pCurrent.IsValid() && !pCurrent->IsRoot())
			{
				if (pCurrent->IsBuryingOrStowing())
				{
					skipBubble = true;
					break;
				}

				worldToSolarSystemTransform = pCurrent->GetParentAndTransform().m_transform * worldToSolarSystemTransform;

				if (!pCurrent->IsPlayer() && pCurrent->IsInstanced())
				{
					visitedInstances.push_back(pCurrent);
					bool matchedAnySlot = false;
					bool mismatchDetected = false;
					size_t fallbackSlot = 1;
					if (visitedInstances.size() == 1 && cachedBubble.m_streamInInstanceEntityIds[0] != INVALID_ENTITYID)
					{
						for (size_t slotIdx = 0; slotIdx < 2; ++slotIdx)
						{
							if (cachedBubble.m_streamInInstanceEntityIds[slotIdx] == pCurrent->GetEntityId())
							{
								matchedAnySlot = true;
								break;
							}
						}
						if (!matchedAnySlot)
						{
							for (size_t emptySlot = 0; emptySlot < 2; ++emptySlot)
							{
								if (instanceEntityIds[emptySlot] == INVALID_ENTITYID)
								{
									fallbackSlot = emptySlot;
									break;
								}
							}
							mismatchDetected = true;
							instanceEntityIds[fallbackSlot] = pCurrent->GetEntityId();
						}
						if (mismatchDetected)
						{
							if (cachedBubble.m_lastInstanceMismatchId != instanceEntityIds[fallbackSlot])
							{
								cigTrace(
									static_cast<ESeverity>(6),
									{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(165) },
									"Instance Entity Mismatch Start",
									"The instance id on the entity did not match the instance that was found as part of the target hierarchy. BubbleId[$$] BubbleInstanceId(slot$$)[$$] LastMismatchInstanceId[$$] CurrentMismatchInstanceId[$$] TargetEntity[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$]",
									STraceScope::GetTraceId(),
									cachedBubble.m_uuid,
									static_cast<int>(fallbackSlot),
									cachedBubble.m_streamInInstanceEntityIds[fallbackSlot],
									cachedBubble.m_lastInstanceMismatchId,
									instanceEntityIds[fallbackSlot],
									cachedBubble.m_pTargetReplicatedEntity->GetEntityId(),
									cachedBubble.m_pTargetReplicatedEntity->GetLookupId().m_index,
									cachedBubble.m_pTargetReplicatedEntity->GetLookupId().m_salt,
									cachedBubble.m_pTargetReplicatedEntity->GetEntityClassName(),
									cachedBubble.m_pTargetReplicatedEntity->GetEntityClassCRC());
								cachedBubble.m_lastInstanceMismatchId = instanceEntityIds[fallbackSlot];
							}
						}
						else if (cachedBubble.m_lastInstanceMismatchId != INVALID_ENTITYID)
						{
							cigTrace(
								static_cast<ESeverity>(6),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(165) },
								"Instance Entity Mismatch End",
								"Bubble is no longer in a part of an instanced hierarchy that does not match its set instance id. BubbleId[$$] BubbleInstanceId(slot$$)[$$] LastMismatchInstanceId[$$] CurrentInstanceId(slot0)[$$] TargetEntity[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$]",
								STraceScope::GetTraceId(),
								cachedBubble.m_uuid,
								static_cast<int>(fallbackSlot),
								cachedBubble.m_streamInInstanceEntityIds[0],
								cachedBubble.m_lastInstanceMismatchId,
								instanceEntityIds[0],
								cachedBubble.m_pTargetReplicatedEntity->GetEntityId(),
								cachedBubble.m_pTargetReplicatedEntity->GetLookupId().m_index,
								cachedBubble.m_pTargetReplicatedEntity->GetLookupId().m_salt,
								cachedBubble.m_pTargetReplicatedEntity->GetEntityClassName(),
								cachedBubble.m_pTargetReplicatedEntity->GetEntityClassCRC());
							cachedBubble.m_lastInstanceMismatchId = INVALID_ENTITYID;
						}
					}
				}

				CigPODWeakPtr<const CReplicatedEntity> pParent = pCurrent->GetParent();
				if (pParent.IsValid() && pParent->GetEntityClassCRC() == 1201409309u)
				{
					solarSystemRootId = pParent->GetEntityId();
				}
				pCurrent = pParent;
			}
		}

		if (skipBubble)
		{
			continue;
		}

		if (visitedInstances.size() > 1)
		{
			cigFld::ContentList contentList(10);
			for (unsigned int instanceIdx = 0; instanceIdx < static_cast<unsigned int>(visitedInstances.size()); ++instanceIdx)
			{
				CigPODWeakPtr<const CReplicatedEntity> pVisited = visitedInstances[instanceIdx];
				CigPODWeakPtr<const CReplicatedEntity> pVisitedParent = pVisited->GetParent();
				contentList.Push(
					"Instance $$: Entity[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$] Parent[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ ]",
					instanceIdx,
					pVisited->GetEntityId(),
					pVisited->GetLookupId().m_index,
					pVisited->GetLookupId().m_salt,
					pVisited->GetEntityClassName(),
					pVisited->GetEntityClassCRC(),
					pVisitedParent->GetEntityId(),
					pVisitedParent->GetLookupId().m_index,
					pVisitedParent->GetLookupId().m_salt,
					pVisitedParent->GetEntityClassName(),
					pVisitedParent->GetEntityClassCRC());
			}
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(165) },
				"Invalid Instance Entity",
				"StarHash does not support nesting instance culled branches of the tree. BubbleId[$$] TargetEntity[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$]",
				STraceScope::GetTraceId(),
				cachedBubble.m_uuid,
				cachedBubble.m_pTargetReplicatedEntity->GetEntityId(),
				cachedBubble.m_pTargetReplicatedEntity->GetLookupId().m_index,
				cachedBubble.m_pTargetReplicatedEntity->GetLookupId().m_salt,
				cachedBubble.m_pTargetReplicatedEntity->GetEntityClassName(),
				cachedBubble.m_pTargetReplicatedEntity->GetEntityClassCRC(),
				contentList);
		}

		const SStarHashServiceQueryBubble::EKind kind = (cachedBubble.m_fSphereRadius != 0.0)
			? SStarHashServiceQueryBubble::EKind::SPHERE
			: SStarHashServiceQueryBubble::EKind::PROJECTED_SIZE;
		const Vec3d streamingPos = worldToSolarSystemTransform * cachedBubble.m_parentOffset;

		SStarHashServiceQueryBubble queryBubble;
		queryBubble.vStreamingPosition = streamingPos;
		queryBubble.fRadius = cachedBubble.m_fSphereRadius;
		queryBubble.nBubbleHost = cachedBubble.m_parentEntityId;
		queryBubble.nConnectionRangeStart = rangeStart;
		queryBubble.nConnectionRangeEnd = rangeEnd;
		queryBubble.eKind = kind;
		queryBubble.nStreamInInstanceEntityIds[0] = instanceEntityIds[0];
		queryBubble.nStreamInInstanceEntityIds[1] = instanceEntityIds[1];
		queryBubble.solarSystemRoot = solarSystemRootId;
		StarHash::s_pEncodeValue(queryBubble.vStreamingPosition, 0.0, queryBubble.starHash);

		arrBuildStarHashServiceQuery.push_back(queryBubble);
	}

	for (const CryGUID& bubbleId : arrEntityLifetimeBubblesToRemove)
	{
		RemoveStreamingBubble(bubbleId);
	}

	pStarHashService->UpdateClientBindCulling(
		arrBuildStarHashServiceQuery,
		arrBubbleConnectionIds,
		m_pReplicationModel,
		allEntitiesBitSet,
		processingConnectionBitset);
}

eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> CStreamingBubbleManager::GatherStreamingBubbleInterestedViews(const SCachedStreamingBubble& bubble) const
{
	eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> result;
	SConnectionId creatorConnId;
	if (std::shared_ptr<IReplicationView> pCreatorView = bubble.m_creatorView.lock())
	{
		creatorConnId = pCreatorView->GetConnectionId();
	}

	if (creatorConnId != SConnectionId())
	{
		const CReplicationModel::SSubscription& sub = m_pReplicationModel->m_subscriptionsArray[creatorConnId.GetIndex()];
		if (sub.pListener != nullptr && sub.pListener->GetConnectionId() == creatorConnId && (sub.events & eRVE_RemoteMethodsAndTokens) != 0)
		{
			result.push_back(creatorConnId);
		}
	}

	if (bubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned)
	{
		SConnectionId ownerConnId;
		if (std::shared_ptr<IReplicationView> pOwnerView = bubble.m_playerOwnerView.lock())
		{
			ownerConnId = pOwnerView->GetConnectionId();
		}

		if (ownerConnId != SConnectionId() && ownerConnId != creatorConnId)
		{
			const CReplicationModel::SSubscription& sub = m_pReplicationModel->m_subscriptionsArray[ownerConnId.GetIndex()];
			if (sub.pListener != nullptr && sub.pListener->GetConnectionId() == ownerConnId && (sub.events & eRVE_RemoteMethodsAndTokens) != 0)
			{
				result.push_back(ownerConnId);
			}
		}
	}

	return result;
}

eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> CStreamingBubbleManager::GatherUpdateBubbleInterestedViews(const SCachedStreamingBubble& bubble) const
{
	eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> result;
	SConnectionId creatorConnId;
	if (std::shared_ptr<IReplicationView> pCreatorView = bubble.m_creatorView.lock())
	{
		creatorConnId = pCreatorView->GetConnectionId();
	}

	SConnectionId ownerConnId;
	if (std::shared_ptr<IReplicationView> pOwnerView = bubble.m_playerOwnerView.lock())
	{
		ownerConnId = pOwnerView->GetConnectionId();
	}

	if (creatorConnId != SConnectionId())
	{
		result.push_back(creatorConnId);
	}

	if (bubble.m_ownerType == EEntityUpdateBubbleOwner::PlayerOwned)
	{
		if (ownerConnId != SConnectionId() && ownerConnId != creatorConnId)
		{
			result.push_back(ownerConnId);
		}

		if (bubble.m_pTargetReplicatedEntity.IsValid())
		{
			const eastl::fixed_vector<std::weak_ptr<IReplicationView>, 2, true, eastl::allocator> interestedViews =
				m_pReplicationModel->GetInterestedServerViewsForEntity(bubble.m_pTargetReplicatedEntity);
			for (const std::weak_ptr<IReplicationView>& pViewWeak : interestedViews)
			{
				if (std::shared_ptr<IReplicationView> pView = pViewWeak.lock())
				{
					const SConnectionId& viewConnId = pView->GetConnectionId();
					if (viewConnId != creatorConnId)
					{
						const CReplicationModel::SSubscription* pSubscription = m_pReplicationModel->GetSubscriptionByConnectionId(viewConnId);
						if (pSubscription != nullptr && (pSubscription->events & eRVE_RemoteMethodsAndTokens) != 0)
						{
							result.push_back(viewConnId);
						}
					}
				}
			}
		}
	}

	return result;
}

void CStreamingBubbleManager::ProcessUpdateBubbleInterestedViews(SCachedStreamingBubble& bubble, const eastl::span<const SConnectionId>& interestedViews)
{
	CCigBitSet<1024> newInterestedViews;
	for (const SConnectionId& connId : interestedViews)
	{
		CRY_ASSERT(connId != SConnectionId());
		const CReplicationModel::SSubscription& sub = m_pReplicationModel->m_subscriptionsArray[connId.GetIndex()];
		if (sub.pListener != nullptr && sub.pListener->GetConnectionId() == connId && (sub.events & eRVE_RemoteMethodsAndTokens) != 0)
		{
			newInterestedViews.Set(connId.GetIndex());
		}
	}

	if (bubble.m_mode == EEntityUpdateBubbleMode::Active)
	{
		const CCigBitSet<1024> bindingViews = newInterestedViews & ~bubble.m_interestedViews;
		m_pReplicationModel->SendUpdateBubbleCreate(bubble, bindingViews);

		const CCigBitSet<1024> unbindingViews = bubble.m_interestedViews & ~newInterestedViews;
		m_pReplicationModel->SendUpdateBubbleRemove(bubble, unbindingViews);
	}

	bubble.m_interestedViews = newInterestedViews;
}

void CStreamingBubbleManager::UpdatePlayerInstanceId(EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId)
{
	cig::phmap_adapter::node_hash_map<EntityId, CryGUID, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator bubbleIdIt =
		m_playerPrimaryBubbleMap.find(playerId);
	if (bubbleIdIt == m_playerPrimaryBubbleMap.end())
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
			"Streaming Bubble Update Instance (Unknown Player)",
			"Could not identify player's primary bubble. This could be because the player has recently been removed. PlayerId[$$] InstanceSlot[$$] EntityId[$$]",
			STraceScope::GetTraceId(),
			playerId,
			static_cast<long>(slot),
			instanceId);
		return;
	}

	eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>>::iterator bubbleIt = m_streamingBubbles.find(bubbleIdIt->second);
	if (bubbleIt != m_streamingBubbles.end())
	{
		bubbleIt->second.m_streamInInstanceEntityIds[static_cast<uint8_t>(slot)] = instanceId;
		return;
	}

	cigTrace(
		static_cast<ESeverity>(3),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(165) },
		"Streaming Bubble Update Instance (Unknown Bubble)",
		"Player was in the PrimaryBubbleMap but the bubble could not be found in the streaming bubble map, this should never happen! PlayerId[$$] InstanceSlot[$$] EntityId[$$]",
		STraceScope::GetTraceId(),
		playerId,
		static_cast<long>(slot),
		instanceId);
}
