#pragma once

#include <atomic>
#include <map>
#include <vector>
#include <EASTL/vector.h>
#include <CigPODWeakPtr.h>
#include <IEntitySystem.h>
#include <ISelectiveOCStreamingManager.h>
#include <Multithreading/CigConcurrentAccessCheck.h>
#include <TagDatabase.h>

class CReplicatedEntity;
class CReplicationModel;
struct ISaveGameSerializerHelper;

class CSelectiveOCStreamingManager : public ISelectiveOCStreamingManager
{
public:
	struct STagEntities
	{
		eastl::vector<CigPODWeakPtr<const CReplicatedEntity>, eastl::allocator> m_entities;
		ESelectiveStreamingMode m_streamingMode;
	};

	struct SSaveGameState
	{
		STag m_tag;
		ESelectiveStreamingMode m_streamingMode;
	};

	explicit CSelectiveOCStreamingManager(CReplicationModel* pReplicationModel);
	~CSelectiveOCStreamingManager() = default;

	virtual void InitializeTagStreamingMode(ESelectiveStreamingMode streamingMode, const STag& tag) override;
	virtual void AddTagForceStreamEntity(const EntityId& entityId, const STag& tag) override;
	virtual void AddTagForceStreamEntities(std::map<STag, std::vector<EntityId>>&& tagsToEntityIds) override;
	virtual void ForceStreamEntitiesByTag(ESelectiveStreamingMode streamingMode, bool waitForStreamIn, const STag& tag) override;
	virtual bool IsWaitingForStreamIn() const override;
	virtual void SaveSerialize(ISaveGameSerializerHelper& serializer) const override;
	virtual void LoadSerialize(ISaveGameSerializerHelper& serializer) override;
	virtual void PostSerialize() override;

	void Update();
	ESelectiveStreamingMode OnEntityCreated(CigPODWeakPtr<const CReplicatedEntity> pRepEnt);

private:
	CReplicationModel* m_pReplicationModel;
	cig::phmap_adapter::node_hash_map<STag, STagEntities, cig::hash<STag>, cig::equal_to<STag>, eastl::allocator> m_tagsToEntities;
	mutable CIGExclusiveAccessCheck m_tagDisabledEntitiesExclusiveAccess;
	eastl::vector<STag, eastl::allocator> m_waitingForTags;
	std::atomic<unsigned int> m_numWaitingForTags;
	cig::phmap_adapter::node_hash_map<EntityId, STag, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_unspawnedEntitiesToTags;
	eastl::vector<SSaveGameState, eastl::allocator> m_tagsPendingStreamIn;
	std::map<STag, std::vector<EntityId>> m_loadedDisabledEntitiesMap;
};
