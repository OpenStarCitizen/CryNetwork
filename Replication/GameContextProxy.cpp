#include "StdAfx.h"
#include "GameContextProxy.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <utility>

#include "CigTrace/CigTrace.h"
#include "CryEntitySystem/IEntity.h"
#include "CryEntitySystem/IEntityComponentNetwork.h"
#include "CryEntitySystem/IEntitySystem.h"
#include "CryNetwork/IGameContext.h"
#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "CryTagDatabase/ITagDatabase.h"
#include "CryTagDatabase/TagList.h"
#include "Multithreading/CigAutoLock.h"
#include "Multithreading/CigCriticalSection.h"
#include "NetCVars.h"
#include "NetScheduler.h"
#include "Network.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/SerializedNetMsgs.h"
#include "Serialized/BitStream.h"
#include "Serialized/SerializedBuffer.h"

namespace
{
	CIGCriticalSection g_illegalParentFilterCS;
	std::unordered_set<uint64_t> g_illegalParentFilter;

	bool ShouldReportedIllegalParent(IEntityPtr pEntity, IEntityPtr pParentEntity)
	{
		CRY_ASSERT(pEntity);
		CRY_ASSERT(pParentEntity);
		const uint64_t key = (static_cast<uint64_t>(static_cast<uint32_t>(pEntity->GetId())) << 32)
			| static_cast<uint64_t>(static_cast<uint32_t>(pParentEntity->GetId()));
		CryAutoLock<CIGCriticalSection> lock(g_illegalParentFilterCS);
		return g_illegalParentFilter.emplace(key).second;
	}
}

CGameContextProxy::CGameContextProxy(IGameContext* pContext)
	: m_pGameContext(pContext)
	, m_replicatedEntityTagFilter()
	, m_constructingSpawnBatches()
	, m_enqueuedSpawnBatches()
	, m_toGameSync("gameContext.toGameSync")
	, m_toGameAsync("gameContext.toGameAsync")
	, m_toGameAsyncParallel()
	, m_updateForceStreamedInEntities(0x186A00u, cig::static_string(""), ~0ULL)
	, m_bShouldInterleave(0)
	, m_interleaveRWLock()
{
	size_t numParallelQueues = 1;
	const int maxParallel = CNetCVars::Get().net_max_parallel_async_to_game_queues;
	if (maxParallel > 0)
	{
		if (gEnv->bDedicated)
		{
			int workerCount = gEnv->pJobManager->GetWorkerThreadCount();
			if (maxParallel < workerCount)
			{
				workerCount = maxParallel;
			}
			numParallelQueues = static_cast<size_t>(workerCount);
		}
	}
	else
	{
		numParallelQueues = 0;
	}

	m_toGameAsyncParallel.reserve(numParallelQueues);
	for (size_t i = 0; i < numParallelQueues; ++i)
	{
		CryStringT<char> queueName;
		queueName.Format("gameContext.toGameAsyncParallel_%zu", i);
		m_toGameAsyncParallel.emplace_back(std::make_unique<CFunctorQueue>(queueName.c_str()));
	}

	SetEntityTagReplicationRules();
}

CGameContextProxy::~CGameContextProxy()
{
	m_pGameContext = nullptr;
	m_updateForceStreamedInEntities.Reset(0);
}

void CGameContextProxy::FlushSyncToGameQueue()
{
	m_toGameSync.EnqueueStopConsumer();
	m_toGameSync.Flush();
}

void CGameContextProxy::PrepareAsyncToGameQueues()
{
	InterleaveAsyncParallelQueue();
	m_toGameAsync.EnqueueStopConsumer();
}

void CGameContextProxy::FlushAsyncToGameQueues()
{
	m_toGameAsync.Flush();
}

bool CGameContextProxy::InitGlobalEstablishmentTasks(IContextEstablisher* pEstablisher)
{
	CRY_ASSERT(cigIsMainThread());
	return m_pGameContext->InitGlobalEstablishmentTasks(pEstablisher);
}

bool CGameContextProxy::InitChannelEstablishmentTasks(
	IContextEstablisher* pEstablisher,
	const SClientConnectionInfo& connectionInfo,
	const SConnectionId& connectionId,
	bool isLocal,
	bool isServer)
{
	CRY_ASSERT(cigIsMainThread());
	return m_pGameContext->InitChannelEstablishmentTasks(pEstablisher, connectionInfo, connectionId, isLocal, isServer);
}

bool CGameContextProxy::HasContextFlag(EGameStartFlags flag) const
{
	return m_pGameContext->HasContextFlag(flag);
}

void CGameContextProxy::RecvGameContextInfo(const char* levelName, const char* gameRules)
{
	CryStringT<char> levelNameStr(levelName);
	CryStringT<char> gameRulesStr(gameRules);
	IGameContext* pGameContext = m_pGameContext;
	m_toGameSync.Push([levelName = std::move(levelNameStr), gameRules = std::move(gameRulesStr), pGameContext]()
	{
		pGameContext->OnRecvGameContextInfo(levelName.c_str(), gameRules.c_str());
	});
}

void CGameContextProxy::SetEntityTagReplicationRules()
{
	if (!gEnv->bEditor)
	{
		std::vector<STag> tags;
		const STag engineComponentsTag = gEnv->pTagDatabase->GetTagFromFullName("Engine.Components");
		const CTagList tagList(engineComponentsTag);
		CTagsDNF exclusions(&tagList);
		gEnv->pTagDatabase->ForEachTag([&tags, &exclusions](STag tag)
		{
			if (!exclusions.Evaluate(CTagList(tag)))
			{
				tags.push_back(tag);
			}
		});

		m_replicatedEntityTagFilter.clear();
		m_replicatedEntityTagFilter.reserve(tags.size());
		for (const STag& tag : tags)
		{
			m_replicatedEntityTagFilter.emplace(tag.id);
		}
	}
}

uint16_t CGameContextProxy::UpdateReplicatedEntity(
	CigPODWeakPtr<CReplicatedEntity> pRepEnt,
	const bool updateAll,
	CCigDynamicBitSet<64>& fromGameDirtyVariablesOut) const
{
	INetworkComponentPtr_NoSpawnChecks pNetComponent = pRepEnt->GetNetworkComponent();
	if (!pNetComponent)
	{
		return 0;
	}

	IEntityPtr pEntity = pNetComponent->GetEntityPtr();
	CRY_ASSERT_MESSAGE(pEntity->IsInitialized(), "Uninitialized entities should be filtered out before getting added to the dirty list");

	uint16_t dirtyMask = 0x800u;
	if (updateAll && pEntity->HasDirtyNetworkState())
	{
		dirtyMask = 0xFFFFu;
	}

	const uint16_t dirtyFlags = pEntity->ConsumeNetworkDirtyFlags(dirtyMask) & dirtyMask;
	uint16_t resultFlags = 0;

	if ((dirtyFlags & 0x800u) != 0)
	{
		fromGameDirtyVariablesOut.Resize(0);
		fromGameDirtyVariablesOut.Resize(pRepEnt->GetNumVariables());
		CRY_ASSERT(fromGameDirtyVariablesOut.None());

		if (pNetComponent->ReadDirtyVariables(pEntity->GetId(), pRepEnt->GetVariableStorage(), fromGameDirtyVariablesOut))
		{
			resultFlags |= 0x800u;
			pRepEnt->UpdateAutoStowPolicy();
		}
	}

	if ((dirtyFlags & static_cast<uint16_t>(~0x800u)) == 0)
	{
		return resultFlags;
	}

	if ((dirtyFlags & 0x1u) != 0)
	{
		const uint32_t newEntityFlags = pEntity->GetFlags();
		const uint32_t currentEntityFlags = pRepEnt->GetEntityFlags();
		const uint32_t flagsDiff = newEntityFlags ^ currentEntityFlags;
		const uint32_t replicatedFlagsMask = (gEnv->pConsole && !gEnv->IsEditor())
			? 0xDEF80000u
			: ((!gEnv->IsEditor() && !gEnv->bIsService) ? 0xDEFFCFC7u : 0xDEF80000u);
		if ((flagsDiff & replicatedFlagsMask) != 0)
		{
			pRepEnt->SetEntityFlags(newEntityFlags);
			resultFlags |= 0x1u;
		}
	}

	IEntityPtr pParentEntity = pEntity->GetParent();
	TComponentPtr<IEntityComponentNetwork> pParentNetComp;
	if (pParentEntity)
	{
		pParentNetComp = pParentEntity->GetComponent<IEntityComponentNetwork>();
		if (!pParentNetComp || !pParentNetComp->IsReplicated())
		{
			cigTrace(
				pParentNetComp ? static_cast<ESeverity>(3) : static_cast<ESeverity>(2),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(144) },
				"Invalid Replicated Entity Parent",
				"$$ parented to entity $$ which does not have a valid EntityComponentNetwork. EntityId[$$] ParentEntityId[$$] ComponentPtr[$$] RepEntHandle[$$]",
				cigTraceFld_Text(pEntity->GetName()),
				cigTraceFld_Text(pParentEntity->GetName()),
				pEntity->GetId(),
				pParentEntity->GetId(),
				pParentNetComp,
				pRepEnt);
		}
	}

	const CigPODWeakPtr<CReplicatedEntity> pNewParentRepEnt = pParentNetComp
		? pParentNetComp->GetReplicatedEntity()
		: CigPODWeakPtr<CReplicatedEntity>();
	const bool isStreamingGroupRoot = (pEntity->GetStreamingGroupRootEntity() == pEntity);
	bool shouldUpdateTransform = ((dirtyFlags & 0xEu) != 0) && (pEntity->GetMoveMode() == 2);

	if ((dirtyFlags & 0x10u) != 0)
	{
		const uint32_t newAttachId = GetParentAttachId(pEntity);
		const CigPODWeakPtr<CReplicatedEntity> pOldParentRepEnt = pRepEnt->GetParent();
		const uint32_t oldAttachId = pRepEnt->GetParentAttachId();

		if (pNewParentRepEnt != pOldParentRepEnt || newAttachId != oldAttachId)
		{
			bool allowParentChange = true;
			if (pNewParentRepEnt.IsValid())
			{
				const bool isUnstreamableEntity = !pRepEnt->IsRoot() && pRepEnt->IsUnstreamable();
				if (isUnstreamableEntity)
				{
					allowParentChange = false;
					if (pParentEntity && pParentEntity->GetComponent<IEntityComponentLightGroup>() && pParentEntity->GetComponent<IVehicle>())
					{
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(205 + static_cast<int>(DevTeam::GetFromSubsystem(PROFILE_VEHICLE))), static_cast<ETraceTag>(190), static_cast<ETraceTag>(94) },
							"IllegalParentChange_VehicleLightGroups",
							"Ignoring illegal parent update  - This is vehicle code trying to move a light group outside of its OC on to a vehicle");
					}
					else if (ShouldReportedIllegalParent(pEntity, pParentEntity))
					{
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(113) },
							"IllegalParentChange",
							"Ignoring illegal parent update on immovable OC spawned entity id=$$ name=\"$$\" - ignored parent was id=$$ name=\"$$\"",
							pEntity->GetId(),
							cigTraceFld_Text(pEntity->GetName()),
							pParentEntity->GetId(),
							cigTraceFld_Text(pParentEntity->GetName()));
					}
				}
				else if (!pRepEnt->IsRoot() && !isStreamingGroupRoot && (pRepEnt->IsUnstreamable() != pNewParentRepEnt->IsUnstreamable()))
				{
					allowParentChange = false;
					CRY_ASSERT_DYNAMIC_MESSAGE(false, "Streamable entities must have a streamable parent unless the entity is also a streaming group root. Unstreamable entities must have an unstreamable parent. id=%llu name=\"%s\" parent id=%llu name=\"%s\"", pEntity->GetId(), pEntity->GetName(), pParentEntity->GetId(), pParentEntity->GetName());
				}
			}

			if (allowParentChange)
			{
				if (pNewParentRepEnt != pOldParentRepEnt)
				{
					if (pRepEnt->IsAlwaysStreamedIn() || pRepEnt->GetForceStreamedInRefCount() != 0)
					{
						m_updateForceStreamedInEntities.EmplaceBack(pOldParentRepEnt, pNewParentRepEnt);
						shouldUpdateTransform = true;
					}
					pRepEnt->SetParent(pNewParentRepEnt, false);
					resultFlags |= 0x10u;
				}
				if (newAttachId != oldAttachId)
				{
					pRepEnt->SetParentAttachId(newAttachId);
					resultFlags |= 0x10u;
				}
			}
		}
	}

	if (shouldUpdateTransform)
	{
		QuatTd newTransform;
		const CigPODWeakPtr<CReplicatedEntity> pActiveParent = pRepEnt->GetParent();
		if (pNewParentRepEnt != pActiveParent && pActiveParent.IsValid())
		{
			newTransform = pActiveParent->GetNetworkComponent()->GetEntityPtr()->GetRelativeTransform(pEntity, false);
		}
		else if (!pParentEntity && pRepEnt->GetParentAttachId() == 0x46C01EB2u)
		{
			newTransform = pEntity->GetSlotLocalTM(0, false);
		}
		else
		{
			newTransform = pEntity->GetLocalTM();
		}

		QuatTd currentTransform = pRepEnt->GetRelativeTransform();
		const float posTol = CNetCVars::Get().net_properties_epsilon_position;
		const float rotTol = CNetCVars::Get().net_properties_epsilon_radians;
		const float scaleTol = CNetCVars::Get().net_properties_epsilon_scale;

		if (std::fabs(newTransform.t.x - currentTransform.t.x) > posTol
			|| std::fabs(newTransform.t.y - currentTransform.t.y) > posTol
			|| std::fabs(newTransform.t.z - currentTransform.t.z) > posTol)
		{
			currentTransform.t = newTransform.t;
			resultFlags |= 0x2u;
		}

		if (std::fabs(newTransform.q.v.x - currentTransform.q.v.x) > rotTol
			|| std::fabs(newTransform.q.v.y - currentTransform.q.v.y) > rotTol
			|| std::fabs(newTransform.q.v.z - currentTransform.q.v.z) > rotTol
			|| std::fabs(newTransform.q.w - currentTransform.q.w) > rotTol)
		{
			currentTransform.q = newTransform.q;
			resultFlags |= 0x4u;
		}

		if (std::fabs(newTransform.s - currentTransform.s) > scaleTol)
		{
			currentTransform.s = newTransform.s;
			resultFlags |= 0x8u;
		}

		if ((resultFlags & 0xEu) != 0)
		{
			const double qNormSq = currentTransform.q.v.x * currentTransform.q.v.x
				+ currentTransform.q.v.y * currentTransform.q.v.y
				+ currentTransform.q.v.z * currentTransform.q.v.z
				+ currentTransform.q.w * currentTransform.q.w;
			const bool validQuat = std::isfinite(currentTransform.q.v.x)
				&& std::isfinite(currentTransform.q.v.y)
				&& std::isfinite(currentTransform.q.v.z)
				&& std::isfinite(currentTransform.q.w)
				&& std::fabs(1.0 - qNormSq) < 0.05;
			const bool validPosScale = std::isfinite(currentTransform.t.x)
				&& std::isfinite(currentTransform.t.y)
				&& std::isfinite(currentTransform.t.z)
				&& std::isfinite(currentTransform.s);
			if (validQuat && validPosScale)
			{
				pRepEnt->SetRelativeTransform(currentTransform);
			}
			else
			{
				resultFlags &= static_cast<uint16_t>(~0xEu);
			}
		}
	}

	if ((dirtyFlags & 0x40u) != 0 && isStreamingGroupRoot != pRepEnt->IsStreamingGroupRoot())
	{
		if (pRepEnt->IsUnstreamable() && !pRepEnt->IsRoot())
		{
			CRY_ASSERT_DYNAMIC_MESSAGE(false, "Unstreamable entities should never change between being a streaming group root and not - id=%llu name=\"%s\"", pEntity->GetId(), pEntity->GetName());
		}
		else if (!pRepEnt->IsRoot())
		{
			CRY_ASSERT_DYNAMIC_MESSAGE(false, "Only replication root entities can change their streaming group root status. Entity id is %llu.", pEntity->GetId());
		}
		else if (!isStreamingGroupRoot && pNewParentRepEnt.IsValid() && (pNewParentRepEnt->IsUnstreamable() != pRepEnt->IsUnstreamable()))
		{
			CRY_ASSERT_DYNAMIC_MESSAGE(false, "Unless the entity is a streaming group root, streamable entities must have a streamable parent and unstreamable entities must have an unstreamable parent - id=%llu name=\"%s\" parent id=%llu name=\"%s\"", pEntity->GetId(), pEntity->GetName(), pParentEntity->GetId(), pParentEntity->GetName());
		}
		else
		{
			pRepEnt->SetStreamingGroupRoot(isStreamingGroupRoot);
			resultFlags |= 0x40u;
		}
	}

	if ((dirtyFlags & 0x80u) != 0)
	{
		if (!pRepEnt->IsRoot()
			&& pRepEnt->GetForceStreamedInRefCount() == 0
			&& !pRepEnt->IsUnstreamable()
			&& !pRepEnt->IsAlwaysStreamedIn()
			&& !pRepEnt->IsMarkedForRemoval()
			&& pRepEnt->CanBeStreamingRoot()
			&& pRepEnt->IsStreamingGroupRoot())
		{
			double newRadius = std::fabs(pEntity->GetStreamingRadius());
			if (newRadius <= 0.0)
			{
				newRadius = static_cast<double>(std::fabs(CNetCVars::Get().net_streaming_radius_default));
			}
			const double oldRadius = pRepEnt->GetStreamingRadius();
			const double radiusTol = static_cast<double>(CNetCVars::Get().net_properties_epsilon_radius);
			if (std::fabs(newRadius - oldRadius) > radiusTol)
			{
				if (gEnv->bServer && !pEntity->IsMarkedForDelete())
				{
					const double warnMinDelta = static_cast<double>(CNetCVars::Get().net_properties_insane_radius_min_change);
					const double radiusDelta = std::fabs(newRadius - oldRadius);
					if (warnMinDelta > 0.0 && oldRadius > 0.0 && radiusDelta > warnMinDelta)
					{
						const double percentChange = (radiusDelta / oldRadius) * 100.0;
						if (percentChange > static_cast<double>(CNetCVars::Get().net_properties_insane_radius_min_percentage_change))
						{
							cigFld::ContentList definingChildren(10);
							pEntity->GatherStreamingRadiusDefiningChildren(definingChildren);
							cigTrace(
								static_cast<ESeverity>(4),
								{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(165) },
								"Large Streaming Radius Change (Network)",
								"The streaming radius of $$ has changed by $$. EntityId[$$] EntityClass[$$($$)] OldRadius[$$] NewRadius[$$] PercentChange[$$] Defining Children[$$]",
								cigTraceFld_Text(pEntity->GetName()),
								cigTraceFld_Float("radiusChange", static_cast<float>(radiusDelta)),
								pEntity->GetId(),
								cigTraceFld_Text("EntityClass", pEntity->GetClass()->GetName()),
								cigTraceFld_UInt("EntityClassCRC", pEntity->GetClass()->GetCRC()),
								cigTraceFld_Float("oldRadius", static_cast<float>(oldRadius)),
								cigTraceFld_Float("newRadius", static_cast<float>(newRadius)),
								cigTraceFld_Float("percentChange", static_cast<float>(percentChange)),
								definingChildren);
						}
					}
				}

				if (std::isfinite(newRadius) && newRadius >= 0.0)
				{
					pRepEnt->SetStreamingRadius(newRadius);
					resultFlags |= 0x80u;
				}
			}
		}
	}

	if ((dirtyFlags & 0x20u) != 0)
	{
		const CTagList& entityTags = pEntity->GetTags();
		std::vector<uint32_t>& repTags = pRepEnt->GetTagsMutable();
		size_t writeIndex = 0;
		bool tagsChanged = false;

		for (const STag& tag : entityTags)
		{
			if (m_replicatedEntityTagFilter.find(tag.id) != m_replicatedEntityTagFilter.end())
			{
				if (writeIndex < repTags.size())
				{
					if (repTags[writeIndex] != tag.id)
					{
						repTags[writeIndex] = tag.id;
						tagsChanged = true;
					}
				}
				else
				{
					repTags.push_back(tag.id);
					tagsChanged = true;
				}
				++writeIndex;
			}
		}

		if (writeIndex < repTags.size())
		{
			tagsChanged = true;
			repTags.resize(writeIndex);
		}

		if (tagsChanged)
		{
			resultFlags |= 0x20u;
		}
	}

	return resultFlags;
}

void CGameContextProxy::RecvBindBatchBegin(
	unsigned int batchId,
	const SConnectionId& connectionId,
	CigFunction<void()>&& asyncSpawnsCompletedCallback)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	std::shared_ptr<IEntitySpawnBatch> pSpawnBatch = gEnv->pEntitySystem->CreateSpawnBatch("", batchId);
	const SBatchIdConnectionId key{ batchId, connectionId };
	std::pair<std::unordered_map<SBatchIdConnectionId, SConstructingSpawnBatch, SBatchIdConnectionId::Hash>::iterator, bool> inserted =
		m_constructingSpawnBatches.emplace(key, pSpawnBatch);
	if (!inserted.second)
	{
		CryFatalError(
			"multiple spawn batches with batchId[%u] connectionId[{%u, %u}]",
			batchId,
			connectionId.GetIndex(),
			connectionId.GetSalt());
	}

	if (CNetCVars::Get().net_debug_netbindbatches != 0)
	{
		CryLogAlways(
			"[net][bind][batch] %s: batchId[%u] connectionId[{%u, %u}] - created spawn batch %p",
			"CGameContextProxy::RecvBindBatchBegin",
			batchId,
			connectionId.GetIndex(),
			connectionId.GetSalt(),
			pSpawnBatch.get());
	}

	const int net_debug_netbindbatches = CNetCVars::Get().net_debug_netbindbatches;
	pSpawnBatch->SetNetworkDeferredFinalize(
		[batchId, asyncSpawnsCompletedCallback = std::move(asyncSpawnsCompletedCallback), net_debug_netbindbatches]() mutable
		{
			if (net_debug_netbindbatches > 1)
			{
				CryLogAlways("[net][bind][batch] %s: batchId[%u] - loading complete", "CGameContextProxy::RecvBindBatchBegin", batchId);
			}
			if (asyncSpawnsCompletedCallback)
			{
				asyncSpawnsCompletedCallback();
			}
		});
}

void CGameContextProxy::RecvBindBatchAddBind(
	unsigned int batchId,
	const SConnectionId& connectionId,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	if (!pRepEnt.IsValid())
	{
		return;
	}

	if (pRepEnt->GetEntityId() == INVALID_ENTITYID)
	{
		CryFatalError("[net] add to batch with invalid entity id batchId[%u]", batchId);
		return;
	}

	const SBatchIdConnectionId key{ batchId, connectionId };
	std::unordered_map<SBatchIdConnectionId, SConstructingSpawnBatch, SBatchIdConnectionId::Hash>::iterator it =
		m_constructingSpawnBatches.find(key);
	if (it == m_constructingSpawnBatches.end())
	{
		CryFatalError("[net] unable to locate active network batchId[%u]", batchId);
		return;
	}

	if (!it->second.m_pSpawnBatch)
	{
		CryFatalError("[net] missing spawn batch for network batchId[%u]", batchId);
		return;
	}

	if (CNetCVars::Get().net_debug_netbindbatches > 1)
	{
		CryLogAlways(
			"[net][bind][batch] %s: batchId[%u] connectionId[{%u, %u}] entityId[%llu]",
			"CGameContextProxy::RecvBindBatchAddBind",
			batchId,
			connectionId.GetIndex(),
			connectionId.GetSalt(),
			static_cast<uint64_t>(pRepEnt->GetEntityId()));
	}

	SEntitySpawnParams entitySpawnParams;
	entitySpawnParams.id = pRepEnt->GetEntityId();
	entitySpawnParams.parentRelativeTransform.SetIdentity();
	entitySpawnParams.nFlags = ENTITY_FLAG_NONE;
	pRepEnt->InitEntitySpawnParams(SConnectionId(), entitySpawnParams);
	std::shared_ptr<IEntitySnapshot> pSnapshot = pRepEnt->CreateEntitySnapshot();

	if ((entitySpawnParams.nFlags & ENTITY_FLAG_PLAYER) != 0)
	{
		if (!m_pGameContext->HasContextFlag(eGSF_Server))
		{
			entitySpawnParams.RemoveFlags(ENTITY_FLAG_TRIGGER_AREAS);
		}
		if (gEnv->bClient)
		{
			SNetworkNodeId playerNodeId;
			if (pSnapshot != nullptr && pSnapshot->Read("networkNodeId", playerNodeId))
			{
				if (gEnv->pNetwork->GetLocalClientNetworkNodeId() == playerNodeId)
				{
					it->second.m_pSpawnBatch->MarkAsLoadBlocking();
				}
			}
		}
	}

	if (it->second.m_spawningEntityCount == 0)
	{
		if (pRepEnt->HasFlags(ENTITY_FLAG_PLAYER)
			|| (pRepEnt->IsStreamingGroupRoot() && !pRepEnt->HasChildBlockingFlags()))
		{
			it->second.m_pSpawnBatch->MarkAsLoadBlocking();
		}
	}

	it->second.m_pSpawnBatch->AddEntity(entitySpawnParams, pSnapshot);
	++it->second.m_spawningEntityCount;
}

void CGameContextProxy::RecvBindBatchWaitingForAsyncSpawns(unsigned int batchId, const SConnectionId& connectionId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	const SBatchIdConnectionId key{ batchId, connectionId };
	std::unordered_map<SBatchIdConnectionId, SConstructingSpawnBatch, SBatchIdConnectionId::Hash>::iterator it =
		m_constructingSpawnBatches.find(key);
	if (it == m_constructingSpawnBatches.end())
	{
		CryFatalError("[net] unable to locate active network batchId[%u]", batchId);
		return;
	}

	std::shared_ptr<IEntitySpawnBatch> pSpawnBatch = std::move(it->second.m_pSpawnBatch);
	m_constructingSpawnBatches.erase(it);

	if (pSpawnBatch)
	{
		std::pair<std::unordered_map<SBatchIdConnectionId, std::weak_ptr<IEntitySpawnBatch>, SBatchIdConnectionId::Hash>::iterator, bool> enqueued =
			m_enqueuedSpawnBatches.emplace(key, pSpawnBatch);
		if (!enqueued.second)
		{
			CryFatalError(
				"multiple spawn batches with batchId[%u] connectionId[{%u, %u}]",
				batchId,
				connectionId.GetIndex(),
				connectionId.GetSalt());
		}

		if (CNetCVars::Get().net_debug_netbindbatches != 0)
		{
			CryLogAlways(
				"[net][bind][batch] %s: bind batchId[%u] connectionId[{%u, %u}] - Close() async",
				"CGameContextProxy::RecvBindBatchWaitingForAsyncSpawns",
				batchId,
				connectionId.GetIndex(),
				connectionId.GetSalt());
		}

		InterleaveAsyncParallelQueue();
		m_toGameAsync.Push([pSpawnBatch]()
		{
			pSpawnBatch->Close();
		});
	}
}

void CGameContextProxy::RecvBindBatchEnd(
	unsigned int batchId,
	const SConnectionId& connectionId,
	const CigFixedSizeFunction<32, 0, void(EReplicatedEntityHandle)>& onAuthorityEstablishedCallback)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	const SBatchIdConnectionId key{ batchId, connectionId };
	std::unordered_map<SBatchIdConnectionId, std::weak_ptr<IEntitySpawnBatch>, SBatchIdConnectionId::Hash>::iterator it =
		m_enqueuedSpawnBatches.find(key);
	if (it == m_enqueuedSpawnBatches.end())
	{
		CryFatalError(
			"[net] RecvBindBatchEnd - unable to locate spawn batch awaiting finalize network batchId[%u] connectionId[{%u, %u}]",
			batchId,
			connectionId.GetIndex(),
			connectionId.GetSalt());
		return;
	}

	std::shared_ptr<IEntitySpawnBatch> pSpawnBatch = it->second.lock();
	m_enqueuedSpawnBatches.erase(it);
	if (!pSpawnBatch)
	{
		return;
	}

	if (CNetCVars::Get().net_debug_netbindbatches > 1)
	{
		CryLogAlways(
			"[net][bind][batch] %s: bind batchId[%u] - DoNetworkDeferredFinalize",
			"CGameContextProxy::RecvBindBatchEnd",
			batchId);
	}

	if (onAuthorityEstablishedCallback)
	{
		pSpawnBatch->NetworkAssignAuthority();
	}

	m_toGameSync.Push([pSpawnBatch]()
	{
		pSpawnBatch->DoNetworkDeferredFinalize();
	});

	InterleaveAsyncParallelQueue();
	m_toGameAsync.Push([pSpawnBatch]()
	{
		pSpawnBatch->ReleaseAfterFinalize();
	});
}

void CGameContextProxy::OnBindBatchCancel(unsigned int batchId, const SConnectionId& connectionId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	const SBatchIdConnectionId key{ batchId, connectionId };
	std::unordered_map<SBatchIdConnectionId, SConstructingSpawnBatch, SBatchIdConnectionId::Hash>::iterator it =
		m_constructingSpawnBatches.find(key);
	if (it != m_constructingSpawnBatches.end())
	{
		m_constructingSpawnBatches.erase(it);
	}
}

void CGameContextProxy::RecvUnbindBatch(std::vector<SEntityRemovalRequest>&& removeRequests)
{
	if (!removeRequests.empty())
	{
		InterleaveAsyncParallelQueue();
		m_toGameAsync.Push([removeRequests = std::move(removeRequests)]()
		{
			gEnv->pEntitySystem->RemoveEntitiesBatch(removeRequests);
		});
	}
}

void CGameContextProxy::RecvRemoteMethodCall(
	unsigned int parallelQueueHash,
	INetworkComponentPtr_NoSpawnChecks pNetComponent,
	SNetworkNodeId fromNodeId,
	SRemoteMethodCall&& remoteCall)
{
	AddToGameAsyncParallelQueue(
		parallelQueueHash,
		[pNetComponent, fromNodeId, remoteCall = std::move(remoteCall)]() mutable
		{
			if (pNetComponent)
			{
				pNetComponent->ReceiveRemoteMethodCall(fromNodeId, std::move(remoteCall));
			}
		});
}

void CGameContextProxy::OnTokenEvent(
	unsigned int parallelQueueHash,
	EntityId entityId,
	INetworkComponentPtr_NoSpawnChecks pNetComponent,
	const STokenEventParams& eventParams)
{
	AddToGameAsyncParallelQueue(
		parallelQueueHash,
		[entityId, pNetComponent, eventParams]()
		{
			if (pNetComponent)
			{
				pNetComponent->OnTokenEvent(entityId, eventParams);
			}
		});
}

void CGameContextProxy::RecvGameNetMsg(const SNetSenderInfo& fromInfo, CBitStream& bitStream)
{
	const size_t remainingBytes = (bitStream.GetBufferBits() - bitStream.GetBitPos() + 7) >> 3;
	CSerializedBuffer data;
	data.resize(remainingBytes);
	bitStream.ReadBytes(data.data(), remainingBytes);

	m_toGameSync.Push([data = std::move(data), fromInfo]()
	{
		gEnv->pNetwork->OnRecvGameNetMsg(fromInfo, data);
	});
}

void CGameContextProxy::ChangeAuthorityReplicationGroups(
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicationRoots,
	bool hasAuthority,
	bool isReplicant)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	std::vector<INetworkComponentPtr_NoSpawnChecks> vecReplicationRootsNetComps;
	vecReplicationRootsNetComps.reserve(replicationRoots.size());

	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : replicationRoots)
	{
		if (pRepEnt.IsValid() && pRepEnt->IsRoot())
		{
			INetworkComponentPtr_NoSpawnChecks pNetComponent = pRepEnt->GetNetworkComponent();
			if (!isReplicant)
			{
				CRY_ASSERT(pNetComponent || isReplicant || !pRepEnt->TestBoundToView(SConnectionId::LocalGameConnectionId()));
			}
			if (pNetComponent)
			{
				vecReplicationRootsNetComps.push_back(pNetComponent);
			}
		}
	}

	if (!vecReplicationRootsNetComps.empty())
	{
		InterleaveAsyncParallelQueue();
		m_toGameAsync.Push([vecReplicationRootsNetComps = std::move(vecReplicationRootsNetComps), bHasAuthority = hasAuthority]()
		{
			for (const INetworkComponentPtr_NoSpawnChecks& pNetComp : vecReplicationRootsNetComps)
			{
				if (pNetComp)
				{
					pNetComp->OnAuthorityChanged(bHasAuthority);
				}
			}
		});
	}
}

void CGameContextProxy::BlockGameSimulation(bool shouldBlock)
{
	m_toGameSync.Push([shouldBlock]()
	{
		gEnv->pSystem->SetBlockGameSimulation(shouldBlock);
	});
}

void CGameContextProxy::RecvTeleportCompleteNotification(SEntityTeleportResult&& result)
{
	m_toGameSync.Push([result = std::move(result)]() mutable
	{
		gEnv->pNetwork->OnRecvTeleportCompleteNotification(std::move(result));
	});
}

void CGameContextProxy::InterleaveAsyncParallelQueue()
{
	m_interleaveRWLock.WLock(cig::static_function_name(__FUNCSIG__), "m_interleaveRWLock", true);
	const uint8_t shouldInterleave = m_bShouldInterleave;
	m_bShouldInterleave = 0;
	if (shouldInterleave != 0)
	{
		for (std::unique_ptr<CFunctorQueue>& pQueue : m_toGameAsyncParallel)
		{
			pQueue->EnqueueStopConsumer();
		}
		InterleaveAsyncParallelQueue();
		m_toGameAsync.Push([this]()
		{
			CNetScheduler& scheduler = CNetwork::Get()->m_scheduler;
			scheduler.QueueParallelFor(
				CNetScheduler::ESchedulerPhase::FlushAsyncParallelToGameQueue,
				m_toGameAsyncParallel.size(),
				[this](size_t index, size_t endIndex)
				{
					for (; index < endIndex; ++index)
					{
						m_toGameAsyncParallel[index]->Flush();
					}
				});
			scheduler.BlockingRunPhase(CNetScheduler::ESchedulerPhase::FlushAsyncParallelToGameQueue);
		});
	}
	m_interleaveRWLock.WUnlock();
}

void CGameContextProxy::ProcessForceStreamedInEntities(
	const CigFixedSizeFunction<8, 0, void(CigPODWeakPtr<CReplicatedEntity>, bool)>& callback)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	const size_t itemCount = m_updateForceStreamedInEntities.Size();
	if (itemCount != 0)
	{
		CNetwork::Get()->m_scheduler.QueueParallelFor(
			CNetScheduler::ESchedulerPhase::UpdateForceStreamedInEntities,
			itemCount,
			[this, &callback](size_t startIndex, size_t endIndex)
			{
				CIG_PROFILE_SECTION(PROFILE_NETWORK, "ProcessForceStreamedInEntitiesIncrement");
				for (size_t i = startIndex; i < endIndex; ++i)
				{
					const SForceStreamedInEntityInfo& info = m_updateForceStreamedInEntities[i];
					if (info.m_pNewParentRepEnt.IsValid() && !info.m_pNewParentRepEnt->HasFlags(ENTITY_FLAG_PLAYER))
					{
						callback(info.m_pNewParentRepEnt, true);
					}
				}
			});
		CNetwork::Get()->m_scheduler.BlockingRunPhase(CNetScheduler::ESchedulerPhase::UpdateForceStreamedInEntities);

		const size_t itemCountAfter = m_updateForceStreamedInEntities.Size();
		CNetwork::Get()->m_scheduler.QueueParallelFor(
			CNetScheduler::ESchedulerPhase::UpdateForceStreamedInEntities,
			itemCountAfter,
			[this, &callback](size_t startIndex, size_t endIndex)
			{
				CIG_PROFILE_SECTION(PROFILE_NETWORK, "ProcessForceStreamedInEntitiesDecrement");
				for (size_t i = startIndex; i < endIndex; ++i)
				{
					const SForceStreamedInEntityInfo& info = m_updateForceStreamedInEntities[i];
					if (info.m_pOldParentRepEnt.IsValid() && !info.m_pOldParentRepEnt->HasFlags(ENTITY_FLAG_PLAYER))
					{
						CRY_ASSERT(info.m_pOldParentRepEnt->GetForceStreamedInRefCount() >= 1);
						callback(info.m_pOldParentRepEnt, false);
					}
				}
			});
		CNetwork::Get()->m_scheduler.BlockingRunPhase(CNetScheduler::ESchedulerPhase::UpdateForceStreamedInEntities);
		m_updateForceStreamedInEntities.Reset(0x27100u);
	}
}
