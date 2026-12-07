#include "StdAfx.h"
#include "Replication/SelectiveOCStreamingManager.h"

#include <limits>
#include <utility>
#include <CigAssert.h>
#include <CigTrace.h>
#include <ISaveGameSerializerHelper.h>
#include <ISystem.h>
#include <Profiling/CigProfile.Collecting.h>
#include <StringUtils.h>
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"

CSelectiveOCStreamingManager::CSelectiveOCStreamingManager(CReplicationModel* pReplicationModel)
	: m_pReplicationModel(pReplicationModel)
	, m_tagDisabledEntitiesExclusiveAccess("m_tagDisabledEntitiesExclusiveAccess")
	, m_numWaitingForTags(0)
{
}

void CSelectiveOCStreamingManager::InitializeTagStreamingMode(ESelectiveStreamingMode streamingMode, const STag& tag)
{
	m_pReplicationModel->m_createQueue.Push([this, tag, streamingMode]()
	{
		CIG_PROFILE_FUNCTION(ePS_Network);
		CAutoExclusiveAccessCheck accessCheck(m_tagDisabledEntitiesExclusiveAccess);

		if (m_tagsToEntities.find(tag) == m_tagsToEntities.end())
		{
			std::pair<cig::phmap_adapter::node_hash_map<STag, STagEntities, cig::hash<STag>, cig::equal_to<STag>, eastl::allocator>::iterator, bool> inserted =
				m_tagsToEntities.try_emplace(tag);
			inserted.first->second.m_streamingMode = streamingMode;
		}
	});
}

void CSelectiveOCStreamingManager::AddTagForceStreamEntity(const EntityId& entityId, const STag& tag)
{
	if (entityId != INVALID_ENTITYID)
	{
		m_pReplicationModel->m_createQueue.Push([this, tag, entityId]()
		{
			m_unspawnedEntitiesToTags.try_emplace(entityId, tag);
		});
	}
}

void CSelectiveOCStreamingManager::AddTagForceStreamEntities(std::map<STag, std::vector<EntityId>>&& tagsToEntityIds)
{
	if (!tagsToEntityIds.empty())
	{
		m_pReplicationModel->m_createQueue.Push([this, tagsToEntityIds = std::move(tagsToEntityIds)]()
		{
			CIG_PROFILE_FUNCTION(ePS_Network);
			for (const std::pair<const STag, std::vector<EntityId>>& tagEntry : tagsToEntityIds)
			{
				for (const EntityId entityId : tagEntry.second)
				{
					if (entityId != INVALID_ENTITYID)
					{
						m_unspawnedEntitiesToTags.try_emplace(entityId, tagEntry.first);
					}
				}
			}

			if (!m_unspawnedEntitiesToTags.empty())
			{
				for (const SSaveGameState& savedState : m_tagsPendingStreamIn)
				{
					ForceStreamEntitiesByTag(savedState.m_streamingMode, false, savedState.m_tag);
				}
				m_tagsPendingStreamIn.clear();
			}
		});
	}
}

void CSelectiveOCStreamingManager::ForceStreamEntitiesByTag(ESelectiveStreamingMode streamingMode, bool waitForStreamIn, const STag& tag)
{
	const bool waitForTaggedEntitiesToSpawn = (streamingMode == ESelectiveStreamingMode::ForceStreamIn) && waitForStreamIn;
	if (waitForTaggedEntitiesToSpawn)
	{
		++m_numWaitingForTags;
	}

	m_pReplicationModel->m_functorQueue.Push([this, streamingMode, tag, waitForTaggedEntitiesToSpawn]()
	{
		CIG_PROFILE_FUNCTION(ePS_Network);
		CAutoExclusiveAccessCheck accessCheck(m_tagDisabledEntitiesExclusiveAccess);

		bool addedWaitingTag = false;
		cig::phmap_adapter::node_hash_map<STag, STagEntities, cig::hash<STag>, cig::equal_to<STag>, eastl::allocator>::iterator tagIt =
			m_tagsToEntities.find(tag);
		if (tagIt != m_tagsToEntities.end())
		{
			STagEntities& tagEntities = tagIt->second;
			const ESelectiveStreamingMode previousStreamingMode = tagEntities.m_streamingMode;
			if (previousStreamingMode != streamingMode)
			{
				tagEntities.m_streamingMode = streamingMode;
				eastl::vector<CigPODWeakPtr<const CReplicatedEntity>, eastl::allocator>::iterator entIt = tagEntities.m_entities.begin();
				while (entIt != tagEntities.m_entities.end())
				{
					const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = *entIt;
					if (!pRepEnt.IsValid())
					{
						entIt = stl::erase_unordered(tagEntities.m_entities, entIt);
						continue;
					}

					if (tagEntities.m_streamingMode != ESelectiveStreamingMode::None)
					{
						if (tagEntities.m_streamingMode == ESelectiveStreamingMode::ForceStreamOut)
						{
							if (previousStreamingMode == ESelectiveStreamingMode::ForceStreamIn)
							{
								cigTrace(
									static_cast<ESeverity>(4),
									{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(165) },
									"Currently Force Streamed In",
									"Tried to set force stream out on an entity that is force streamed in. Resetting the entity state before attempting to force stream out. id=$$ name=\"$$\"",
									STraceScope::GetTraceId(),
									pRepEnt->GetEntityId(),
									pRepEnt->GetName());
								m_pReplicationModel->SetForceStreamIn(pRepEnt, false);
							}
							m_pReplicationModel->SetForceStreamOut(pRepEnt, true);
						}
						else if (tagEntities.m_streamingMode == ESelectiveStreamingMode::ForceStreamIn)
						{
							m_pReplicationModel->SetForceStreamIn(pRepEnt, true);
						}
						else
						{
							CRY_ASSERT_MESSAGE(false, "Passed Invalid Selective Streaming Mode");
						}
					}
					else if (previousStreamingMode == ESelectiveStreamingMode::ForceStreamOut)
					{
						m_pReplicationModel->SetForceStreamOut(pRepEnt, false);
					}
					else if (previousStreamingMode == ESelectiveStreamingMode::ForceStreamIn)
					{
						m_pReplicationModel->SetForceStreamIn(pRepEnt, false);
					}

					++entIt;
				}

				if (tagEntities.m_entities.empty())
				{
					m_tagsToEntities.erase(tagIt);
					if (waitForTaggedEntitiesToSpawn)
					{
						const unsigned int remaining = --m_numWaitingForTags;
						if (remaining < m_waitingForTags.size())
						{
							CRY_ASSERT_MESSAGE(false, "Lost count of how many tags need waiting on");
						}
					}
					return;
				}

				if (waitForTaggedEntitiesToSpawn)
				{
					addedWaitingTag = stl::push_back_unique(m_waitingForTags, tag);
				}
			}
		}

		if (waitForTaggedEntitiesToSpawn && !addedWaitingTag)
		{
			const unsigned int remaining = --m_numWaitingForTags;
			if (remaining < m_waitingForTags.size())
			{
				CRY_ASSERT_MESSAGE(false, "Lost count of how many tags need waiting on");
			}
		}
	});
}

bool CSelectiveOCStreamingManager::IsWaitingForStreamIn() const
{
	return m_numWaitingForTags != 0;
}

void CSelectiveOCStreamingManager::SaveSerialize(ISaveGameSerializerHelper& serializer) const
{
	CAutoExclusiveAccessCheck accessCheck(m_tagDisabledEntitiesExclusiveAccess);

	CRY_ASSERT_MESSAGE(m_tagsToEntities.size() < std::numeric_limits<TSaveGameChildrenCount>::max(), "Number of tags is higher than max");
	serializer.BeginSaveGroup("SelectiveOCStreamingManager", static_cast<TSaveGameChildrenCount>(m_tagsToEntities.size()));

	for (const std::pair<const STag, STagEntities>& tagPair : m_tagsToEntities)
	{
		const STagEntities& tagEntities = tagPair.second;
		CRY_ASSERT_MESSAGE(tagEntities.m_entities.size() < std::numeric_limits<TSaveGameChildrenCount>::max(), "Number of entities per tag is higher than max");
		serializer.BeginSaveGroup("TagEntry", static_cast<TSaveGameChildrenCount>(tagEntities.m_entities.size()));

		const char* sTagGuid = gEnv->pTagDatabase->GetTagGUID(tagPair.first);
		const CryStackStringT<char, 512> tagGuidStr = (sTagGuid != nullptr) ? CryStackStringT<char, 512>(sTagGuid) : CryStackStringT<char, 512>();
		serializer.SetAttribute("Tag", tagGuidStr);

		const int streamingModeValue = static_cast<int>(tagEntities.m_streamingMode);
		serializer.SetAttribute("StreamingMode", streamingModeValue);

		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : tagEntities.m_entities)
		{
			serializer.BeginSaveGroup("Entity", 0);
			const EntityId entityId = pRepEnt.IsValid() ? pRepEnt->GetEntityId() : INVALID_ENTITYID;
			serializer.SetAttribute("Id", entityId);
			serializer.EndGroup();
		}

		serializer.EndGroup();
	}

	serializer.EndGroup();
}

void CSelectiveOCStreamingManager::LoadSerialize(ISaveGameSerializerHelper& serializer)
{
	TSaveGameChildrenCount numTags = 0;
	serializer.BeginLoadGroup("SelectiveOCStreamingManager", numTags);

	for (TSaveGameChildrenCount tagIdx = 0; tagIdx < numTags; ++tagIdx)
	{
		TSaveGameChildrenCount numEntities = 0;
		serializer.BeginLoadNextChild(numEntities);

		CryStackStringT<char, 512> tagGuidStr;
		serializer.GetAttribute("Tag", tagGuidStr);
		const STag tag = gEnv->pTagDatabase->GetTagFromGUID(tagGuidStr.c_str());

		int streamingModeValue = 0;
		serializer.GetAttribute("StreamingMode", streamingModeValue);
		const ESelectiveStreamingMode streamingMode = static_cast<ESelectiveStreamingMode>(streamingModeValue);
		if (streamingMode == ESelectiveStreamingMode::None)
		{
			m_tagsPendingStreamIn.emplace_back(tag, streamingMode);
		}

		std::vector<EntityId> entities;
		entities.reserve(numEntities);
		for (TSaveGameChildrenCount entIdx = 0; entIdx < numEntities; ++entIdx)
		{
			serializer.BeginLoadNextChild();
			EntityId entityId = INVALID_ENTITYID;
			serializer.GetAttribute("Id", entityId);
			entities.push_back(entityId);
			serializer.EndGroup();
		}

		m_loadedDisabledEntitiesMap[tag] = std::move(entities);
		serializer.EndGroup();
	}

	serializer.EndGroup();
}

void CSelectiveOCStreamingManager::PostSerialize()
{
	if (!m_loadedDisabledEntitiesMap.empty())
	{
		std::map<STag, std::vector<EntityId>> loadedMap = std::move(m_loadedDisabledEntitiesMap);
		m_loadedDisabledEntitiesMap.clear();
		AddTagForceStreamEntities(std::move(loadedMap));
	}
}

void CSelectiveOCStreamingManager::Update()
{
	CIG_PROFILE_FUNCTION(ePS_Network);
	CAutoExclusiveAccessCheck accessCheck(m_tagDisabledEntitiesExclusiveAccess);

	const size_t numWaitingForTagsAtStart = m_waitingForTags.size();
	eastl::vector<STag, eastl::allocator>::iterator tagIt = m_waitingForTags.begin();
	while (tagIt != m_waitingForTags.end())
	{
		const STag& tag = *tagIt;
		bool stillWaiting = false;

		cig::phmap_adapter::node_hash_map<STag, STagEntities, cig::hash<STag>, cig::equal_to<STag>, eastl::allocator>::iterator mapIt =
			m_tagsToEntities.find(tag);
		if (mapIt != m_tagsToEntities.end())
		{
			STagEntities& tagEntities = mapIt->second;
			if (tagEntities.m_streamingMode != ESelectiveStreamingMode::ForceStreamOut)
			{
				eastl::vector<CigPODWeakPtr<const CReplicatedEntity>, eastl::allocator>::iterator entIt = tagEntities.m_entities.begin();
				while (entIt != tagEntities.m_entities.end())
				{
					const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = *entIt;
					if (!pRepEnt.IsValid())
					{
						entIt = stl::erase_unordered(tagEntities.m_entities, entIt);
						continue;
					}

					if (!pRepEnt->HasAuthoritativeHost())
					{
						stillWaiting = true;
						break;
					}

					++entIt;
				}

				if (!stillWaiting)
				{
					for (const std::pair<const EntityId, STag>& unspawnedEntry : m_unspawnedEntitiesToTags)
					{
						if (unspawnedEntry.second == tag)
						{
							stillWaiting = true;
							break;
						}
					}
				}
			}
		}

		if (stillWaiting)
		{
			++tagIt;
		}
		else
		{
			tagIt = m_waitingForTags.erase(tagIt);
		}
	}

	CRY_ASSERT(numWaitingForTagsAtStart >= m_waitingForTags.size());
	const int completedTags = static_cast<int>(numWaitingForTagsAtStart - m_waitingForTags.size());
	const unsigned int remaining = m_numWaitingForTags.fetch_sub(completedTags) - completedTags;
	if (remaining < m_waitingForTags.size())
	{
		CRY_ASSERT_MESSAGE(false, "Lost count of how many tags need waiting on");
	}
}

ESelectiveStreamingMode CSelectiveOCStreamingManager::OnEntityCreated(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	CAutoExclusiveAccessCheck accessCheck(m_tagDisabledEntitiesExclusiveAccess);

	if (pRepEnt.IsValid())
	{
		const EntityId entityId = pRepEnt->GetEntityId();
		cig::phmap_adapter::node_hash_map<EntityId, STag, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator unspawnedIt =
			m_unspawnedEntitiesToTags.find(entityId);
		if (unspawnedIt != m_unspawnedEntitiesToTags.end())
		{
			std::pair<cig::phmap_adapter::node_hash_map<STag, STagEntities, cig::hash<STag>, cig::equal_to<STag>, eastl::allocator>::iterator, bool> tagInsert =
				m_tagsToEntities.try_emplace(unspawnedIt->second);
			STagEntities& tagEntities = tagInsert.first->second;
			tagEntities.m_entities.push_back(pRepEnt);

			const ESelectiveStreamingMode streamingMode = tagEntities.m_streamingMode;
			if (streamingMode != ESelectiveStreamingMode::None)
			{
				if (streamingMode == ESelectiveStreamingMode::ForceStreamOut)
				{
					m_pReplicationModel->SetForceStreamOut(pRepEnt, true);
				}
				else if (streamingMode == ESelectiveStreamingMode::ForceStreamIn)
				{
					m_pReplicationModel->SetForceStreamIn(pRepEnt, true);
				}
				else
				{
					CRY_ASSERT_MESSAGE(false, "Passed Invalid Selective Streaming Mode");
				}
			}

			m_unspawnedEntitiesToTags.erase(unspawnedIt);
			return streamingMode;
		}
	}

	return ESelectiveStreamingMode::None;
}
