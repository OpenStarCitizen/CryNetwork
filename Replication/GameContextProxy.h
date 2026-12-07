#pragma once

#include <cstdint>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <EASTL/span.h>

#include "CigFixedSizeFunction.h"
#include "CigFunction.h"
#include "CryEntitySystem/IEntity.h"
#include "Gateway/ConnectionIdManager.h"
#include "Memory/CigPODWeakPtr.h"
#include "Multithreading/CigRWLock.h"
#include "Multithreading/CigThreadSafeObjectContainer.h"
#include "Utils/FunctorQueue.h"
#include "Replication/ReplicationDefs.h"
#include "Utils/INetworkComponentPtr_NoSpawnChecks.h"

class CBitStream;
class CReplicatedEntity;
struct IContextEstablisher;
struct IEntitySpawnBatch;
struct IGameContext;
struct SClientConnectionInfo;
struct SEntityRemovalRequest;
struct SEntityTeleportResult;
struct SNetSenderInfo;
struct SNetworkNodeId;
struct SRemoteMethodCall;
struct STokenEventParams;
enum EGameStartFlags : uint32_t;
template <unsigned int N> class CCigDynamicBitSet;

class alignas(32) CGameContextProxy
{
public:
	struct SBatchIdConnectionId
	{
		struct Hash
		{
			size_t operator()(const SBatchIdConnectionId& key) const
			{
				const uint64_t combined = (static_cast<uint64_t>(key.m_batchId) << 32) | static_cast<uint64_t>(key.m_connectionId.GetAsUInt32());
				return std::hash<uint64_t>()(combined);
			}
		};

		bool operator==(const SBatchIdConnectionId& other) const
		{
			return m_batchId == other.m_batchId && m_connectionId == other.m_connectionId;
		}

		unsigned int m_batchId = 0;
		SConnectionId m_connectionId;
	};

	struct SConstructingSpawnBatch
	{
		std::shared_ptr<IEntitySpawnBatch> m_pSpawnBatch;
		unsigned int m_spawningEntityCount = 0;
	};

	struct SForceStreamedInEntityInfo
	{
		CigPODWeakPtr<CReplicatedEntity> m_pOldParentRepEnt;
		CigPODWeakPtr<CReplicatedEntity> m_pNewParentRepEnt;
	};

	explicit CGameContextProxy(IGameContext* pContext);
	~CGameContextProxy();

	void FlushSyncToGameQueue();
	void PrepareAsyncToGameQueues();
	void FlushAsyncToGameQueues();

	bool InitGlobalEstablishmentTasks(IContextEstablisher* pEstablisher);
	bool InitChannelEstablishmentTasks(
		IContextEstablisher* pEstablisher,
		const SClientConnectionInfo& connectionInfo,
		const SConnectionId& connectionId,
		bool isLocal,
		bool isServer);
	bool HasContextFlag(EGameStartFlags flag) const;

	void RecvGameContextInfo(const char* levelName, const char* gameRules);
	uint16_t UpdateReplicatedEntity(
		CigPODWeakPtr<CReplicatedEntity> pRepEnt,
		const bool updateAll,
		CCigDynamicBitSet<64>& fromGameDirtyVariablesOut) const;

	void RecvBindBatchBegin(
		unsigned int batchId,
		const SConnectionId& connectionId,
		CigFunction<void()>&& asyncSpawnsCompletedCallback);
	void RecvBindBatchAddBind(
		unsigned int batchId,
		const SConnectionId& connectionId,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void RecvBindBatchWaitingForAsyncSpawns(
		unsigned int batchId,
		const SConnectionId& connectionId);
	void RecvBindBatchEnd(
		unsigned int batchId,
		const SConnectionId& connectionId,
		const CigFixedSizeFunction<32, 0, void(EReplicatedEntityHandle)>& onAuthorityEstablishedCallback);
	void OnBindBatchCancel(
		unsigned int batchId,
		const SConnectionId& connectionId);

	void RecvUnbindBatch(std::vector<SEntityRemovalRequest>&& removeRequests);
	void RecvRemoteMethodCall(
		unsigned int parallelQueueHash,
		INetworkComponentPtr_NoSpawnChecks pNetComponent,
		SNetworkNodeId fromNodeId,
		SRemoteMethodCall&& remoteCall);
	void OnTokenEvent(
		unsigned int parallelQueueHash,
		EntityId entityId,
		INetworkComponentPtr_NoSpawnChecks pNetComponent,
		const STokenEventParams& eventParams);
	void RecvGameNetMsg(const SNetSenderInfo& fromInfo, CBitStream& bitStream);
	void ChangeAuthorityReplicationGroups(
		const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicationRoots,
		bool hasAuthority,
		bool isReplicant);
	void BlockGameSimulation(bool shouldBlock);
	void RecvTeleportCompleteNotification(SEntityTeleportResult&& result);
	void ProcessForceStreamedInEntities(
		const CigFixedSizeFunction<8, 0, void(CigPODWeakPtr<CReplicatedEntity>, bool)>& callback);

private:
	void SetEntityTagReplicationRules();
	void InterleaveAsyncParallelQueue();

	template <typename TFunctor>
	void AddToGameAsyncParallelQueue(size_t hash, TFunctor&& functor)
	{
		if (!m_toGameAsyncParallel.empty())
		{
			m_interleaveRWLock.RLock(cig::static_function_name(__FUNCSIG__), "m_interleaveRWLock", true);
			const size_t queueIndex = hash % m_toGameAsyncParallel.size();
			m_toGameAsyncParallel[queueIndex]->Push(std::move(functor));
			m_bShouldInterleave = 1;
			m_interleaveRWLock.RUnlock();
		}
		else
		{
			m_toGameAsync.Push(std::move(functor));
		}
	}

	IGameContext* m_pGameContext = nullptr;
	std::unordered_set<unsigned int> m_replicatedEntityTagFilter;
	std::unordered_map<
		SBatchIdConnectionId,
		SConstructingSpawnBatch,
		SBatchIdConnectionId::Hash> m_constructingSpawnBatches;
	std::unordered_map<
		SBatchIdConnectionId,
		std::weak_ptr<IEntitySpawnBatch>,
		SBatchIdConnectionId::Hash> m_enqueuedSpawnBatches;
	CFunctorQueue m_toGameSync;
	CFunctorQueue m_toGameAsync;
	std::vector<std::unique_ptr<CFunctorQueue>> m_toGameAsyncParallel;
	CIGThreadSafeObjectContainer<SForceStreamedInEntityInfo> m_updateForceStreamedInEntities;
	uint8_t m_bShouldInterleave = 0;
	CIGRWLock m_interleaveRWLock;
};
