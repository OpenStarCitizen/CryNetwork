#pragma once

#include <memory>
#include <vector>
#include <EASTL/fixed_vector.h>
#include <EASTL/span.h>
#include <EASTL/vector_map.h>
#include <CigBitSet.h>
#include <CigPODWeakPtr.h>
#include <CryGUID.h>
#include <IEntitySystem.h>
#include <IEntityStreamingManager.h>
#include <CryMath/Cry_Geo.h>
#include "Utils/FunctorQueue.h"
#include "Replication/ReplicationDefs.h"

class CReplicatedEntity;
class CReplicationModel;
class CStarHashService;
struct IReplicationView;

struct SCachedStreamingBubble : public SActiveStreamingBubble
{
	std::weak_ptr<IReplicationView> m_playerOwnerView;
	std::weak_ptr<IReplicationView> m_creatorView;
	CigPODWeakPtr<const CReplicatedEntity> m_pTargetReplicatedEntity;
	CCigBitSet<1024> m_interestedViews;
	EntityId m_lastInstanceMismatchId;
};

class alignas(64) CStreamingBubbleManager
{
public:
	CStreamingBubbleManager(CReplicationModel* pReplicationModel, bool hasStarHash)
		: m_pReplicationModel(pReplicationModel)
		, m_hasStarHash(hasStarHash)
	{
	}

	void ReadUpdateBubblesFromGame();
	void CreateStreamingBubble(SActiveStreamingBubble&& bubble, std::weak_ptr<IReplicationView> pViewWeak);
	void UpdateStreamingBubble(SActiveStreamingBubble&& bubble);
	void RemoveStreamingBubble(CryGUID bubbleId);
	void UpdateBindCulling(const CCigBitSet<1024>& allEntitiesBitSet, CStarHashService* pStarHashService);
	void UpdatePlayerInstanceId(EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId);

private:
	bool CheckAndTrackNewEntityLifetimeBubble(const SCachedStreamingBubble& bubble, std::weak_ptr<IReplicationView> pViewWeak);
	eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> GatherStreamingBubbleInterestedViews(const SCachedStreamingBubble& bubble) const;
	eastl::fixed_vector<SConnectionId, 4, true, eastl::allocator> GatherUpdateBubbleInterestedViews(const SCachedStreamingBubble& bubble) const;
	void ProcessUpdateBubbleInterestedViews(SCachedStreamingBubble& bubble, const eastl::span<const SConnectionId>& interestedViews);

private:
	friend class CReplicationModel;

	eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>, eastl::allocator, eastl::vector<eastl::pair<CryGUID, SCachedStreamingBubble>, eastl::allocator>> m_streamingBubbles;
	cig::phmap_adapter::node_hash_map<EntityId, CryGUID, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_playerPrimaryBubbleMap;
	cig::phmap_adapter::node_hash_map<EntityId, CryGUID, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_entityToLifetimeBubbleId;
	CReplicationModel* m_pReplicationModel;
	cig::phmap_adapter::node_hash_map<CryGUID, _smart_ptr<IEntityStreamingBubble>, cig::hash<CryGUID>, cig::equal_to<CryGUID>, eastl::allocator> m_trackedEntitySystemBubbles;
	CFunctorQueue m_trackedBubbleChanges;
	bool m_hasStarHash;
};
