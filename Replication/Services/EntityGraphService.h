#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <memory>
#include <queue>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <EASTL/deque.h>
#include <EASTL/span.h>
#include <EASTL/vector.h>

#include <CigServices/AsyncClient.h>
#include <CigServices/ICIGPushSystemSubscriptions.h>
#include <CryCore/Containers/FixedDeque.h>
#include <CryCore/Function/CigFunction.h>
#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>
#include <CryCore/SmartPtr.h>
#include <CryCore/ThreadSafeAccess.h>
#include <CryEntitySystem/IEntity.h>
#include <CryNetwork/INetwork.h>
#include <CrySystem/StartupConfig/CigStartupConfig.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Trace/STraceScope.h>
#include <CryThreading/CigBackgroundWork.h>
#include <CryThreading/CigCriticalSection.h>
#include <CryThreading/CigRWLock.h>
#include <sc/external/services/entitygraph/v1/entitygraph.pb.h>
#include <sc/internal/services/entitygraph/v1/entitygraph.grpc.pb.h>
#include <sc/internal/services/entitygraph/v1/entitygraph.pb.h>

#include <Network/SequenceNumber.h>
#include "Utils/FunctorQueue.h"
#include "Utils/NetTimer.h"
#include "Replication/ReplicationDefs.h"
#include "Serialized/SerializedEntityLayout.h"
#include "Replication/SerializedMsgTypes.h"
#include "Replication/Services/EntityGraph/Stats.h"
#include "Replication/Services/EntityGraphRateLimiter.h"
#include "Replication/Services/EntityGraphServiceRequests.h"
#include "Replication/Services/LeakyBucket.h"

class CReplicatedEntity;
class CReplicatedEntityView;
class CReplicationViewEntityGraph;
struct SReplicatedEntityBlockCreator;

struct SEntityGraphConfig final : public StartupConfig::IConfig
{
public:
	StartupConfig::SValue<bool> query_variable_filtering;
	StartupConfig::SValue<bool> stow_variable_filtering;

private:
	friend struct StartupConfig::SAutoRegisterConfig<SEntityGraphConfig>;
	explicit SEntityGraphConfig(StartupConfig::IConfigManager* pManager);
};

struct SQueryResponse
{
	SQueryResponse(
		sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
		std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pQueryContext,
		SEntityGraphServiceQuery::SQueryResponseParams&& params,
		SReplicatedEntityBlockCreator&& allocationBlock);
	~SQueryResponse() = default;

	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse m_response;
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> m_pQueryContext;
	SEntityGraphServiceQuery::SQueryResponseParams m_params;
	SReplicatedEntityBlockCreator m_allocationBlock;
};

struct SEntityGraphServiceStats
{
	uint32_t m_numPendingStows = 0;
	uint32_t m_numPendingBuries = 0;
};

class alignas(64) CEntityGraphService
{
public:
	struct SRequestId
	{
		SRequestId() = default;
		SRequestId(const STraceId& traceId, const char* pszCommandId);
		SRequestId(
			const STraceId& traceId,
			EntityId entityId,
			CSequenceNumber<uint32_t> entitySeq,
			CSequenceNumber<uint32_t> mutationSeq)
			: m_traceId(traceId)
			, m_entityId(entityId)
			, m_entitySequenceNumber(entitySeq)
			, m_mutationSequenceNumber(mutationSeq)
		{
		}

		std::string ToString() const;

		STraceId m_traceId;
		EntityId m_entityId = INVALID_ENTITYID;
		CSequenceNumber<uint32_t> m_entitySequenceNumber;
		CSequenceNumber<uint32_t> m_mutationSequenceNumber;
	};

	struct SQueuedMutationAcknowledgment
	{
		SRequestId m_requestId;
		bool m_acknowledgeSuccess = false;
	};

	struct SResendableRequest
	{
		SRequestId m_requestId;
		uint16_t m_dirtyFlags = 0;
		CigPODWeakPtr<CReplicatedEntityView> m_pRepEntView;
	};

	struct SMutationSlidingWindow
	{
		struct SQueuedRequest
		{
			CTimeValue m_asyncTimeAdded;
			SRequestId m_requestId;
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest m_request;
		};

		SMutationSlidingWindow() = default;
		~SMutationSlidingWindow() = default;

		CIGCriticalSection m_lock;
		CFixedDeque<SQueuedRequest, 1000> m_queue;
		CSequenceNumber<uint32_t> m_sequenceNext;
		CSequenceNumber<uint32_t> m_sequenceUnsent;
		CSequenceNumber<uint32_t> m_sequenceUnacknowledged;
		float m_delay = 0.0f;
		uint32_t m_sends = 0;
	};

	struct SQueryResponseQueue
	{
		SQueryResponseQueue() = default;
		~SQueryResponseQueue() = default;

		void Push(
			sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
			std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext,
			SEntityGraphServiceQuery::SQueryResponseParams&& params,
			size_t entityCount);
		std::shared_ptr<SQueryResponse> Pop();
		bool IsEmpty();
		size_t GetSize();

		eastl::deque<std::shared_ptr<SQueryResponse>, eastl::allocator, 512> m_queue;
		CIGRWLock m_queueLock;
		eastl::vector<SBackgroundWorkState> m_runningJobStates;
		std::atomic<uint32_t> m_nodeCount{ 0 };
	};

	CEntityGraphService(
		CReplicationViewEntityGraph& view,
		CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>& client);
	~CEntityGraphService();

	bool MutateEntity(CigPODWeakPtr<CReplicatedEntityView> pRepEntView, uint16_t dirtyFlags, bool isResend);
	uint32_t UpdateWrite(uint32_t maxMutations);
	void RequestZoneHosts(
		EntityId entityId,
		std::shared_ptr<CFunctorQueue> pQueue,
		CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)>&& streamingGroupCallback,
		CigFunction<bool(EEntityGraphResponseCode)>&& endCallback);
	void RequestStreamingGroup(
		EntityId entityId,
		CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)>&& streamingGroupCallback,
		CigFunction<bool(EEntityGraphResponseCode)>&& endCallback,
		cig::eg::EQueryType queryType);
	void RequestUniverseUnstreamables(
		CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)>&& streamingGroupCallback,
		CigFunction<bool(EEntityGraphResponseCode)>&& endCallback);
	void QueueEntityQueryResponse(
		SEntityGraphServiceQuery::SQueryResponseParams&& params,
		const std::shared_ptr<SEntityGraphServiceQuery::SQueryContext>& pUserContext,
		sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response);
	void UpdateResponseQueues();
	void FlushCompletedRequests();
	bool HasActivationListener();
	void ListenForActivation(CigFunction<void(EntityId, const SInventoryId&)>&& callback);
	void StowBatchBegin(uint32_t batchId);
	void StowBatchBeginStow(uint32_t batchId);
	void StowBatchPrepare(uint32_t batchId, EntityId rootEntityId, CigPODWeakPtr<const CReplicatedEntityView> pRepEntView);
	void StowBatchEndStow(uint32_t batchId, EntityId rootEntityId, const SStowRequest& stowRequest);
	void StowBatchEnd(uint32_t batchId);
	void Bury(
		CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt,
		const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entitiesToBury);
	void PushStowCompleteNotification(EntityId entityId, const SStowRequest& stowRequest, const CigError& status);
	void ListenForCrossShardStows(CigFunction<void(EntityId)>&& callback);
	void ListenForForeignStows(CigFixedSizeFunction<8, 0, void(const eastl::span<EntityId>&)>&& callback);
	void ListenForEntityOwnershipChanges(
		CigFixedSizeFunction<8, 0, void(EntityId, const SReplicatedOwnership&)>&& callback);
	void ProcessPendingStowsAndBuries();
	void ProcessMutationAcknowledgments(
		const CigTemporaryFunction<void(const SQueuedMutationAcknowledgment&)>& callback);
	SEntityGraphServiceStats GetEntityGraphServiceStats() const;

	CReplicationViewEntityGraph* GetReplicationView() const
	{
		return m_view;
	}

	void DecrementPendingStows()
	{
		_InterlockedDecrement(reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingStows));
	}

private:
	template <typename T>
	struct SStowBuryBatch
	{
		SEntityGraphServiceRequest_Batched<T> batch;
		T* currentRequest = nullptr;
		STraceId traceId;
	};

	template <typename T>
	struct STransmutationBatch
	{
		T m_request;
		STraceId m_traceId;
	};

	class CEntityGraphResponseProcessor
	{
	public:
		CEntityGraphResponseProcessor(
			const SEntityGraphServiceQuery::SQueryResponseParams& params,
			const SConnectionId& creatorConnectionId);

		void ProcessNode(
			const sc::external::services::entitygraph::v1::Node& node,
			SReplicatedEntityBlockCreator& allocBlock,
			EntityId queryRoot,
			SQueryMetadata& metadata);
		bool ProcessEdge(
			const sc::external::services::entitygraph::v1::EntityEdge& edge,
			const std::shared_ptr<SEntityGraphServiceQuery::SQueryContext>& pQueryContext);
		void CleanupRequest();
		static SNetworkBindParams CreateEntityNetworkBindParams(
			EntityId entityId,
			const sc::external::services::entitygraph::v1::NodeProperties& properties,
			CSerializedEntityLayout&& layout);
		static uint32_t ConvertAttachmentTypeToItemPortDefId(
			const sc::external::services::entitygraph::v1::EntityEdgeProperties& properties);

		const SEntityGraphConfig* m_config = nullptr;
		const SEntityGraphServiceQuery::SQueryResponseParams* m_params = nullptr;
		std::unordered_map<
			EntityId,
			CigPODWeakPtr<CReplicatedEntity>,
			std::hash<EntityId>,
			std::equal_to<EntityId>,
			TempAllocator<std::pair<const EntityId, CigPODWeakPtr<CReplicatedEntity>>>> m_repEntMap;
		std::unordered_map<
			EntityId,
			CSerializedEntityLayout,
			std::hash<EntityId>,
			std::equal_to<EntityId>,
			TempAllocator<std::pair<const EntityId, CSerializedEntityLayout>>> m_processedSnapshots;
		std::set<
			CigPODWeakPtr<CReplicatedEntity>,
			std::less<CigPODWeakPtr<CReplicatedEntity>>,
			TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> m_externalStreamingGroupRoots;
		std::set<
			std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>,
			std::less<std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>>,
			TempAllocator<std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>>> m_recurseOnIds;
		const SConnectionId m_creatorConnectionId;
	};

	void InitEntityGraphStream();
	void RegisterSubscriptions();
	void AttachCommand(
		sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void ChangeLocationCommand(
		sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
		uint16_t dirtyFlags);
	void ChangeFlagsCommand(
		sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void AddRemoveLabelsCommand(
		sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void ChangeSnapshotCommand(
		sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
		CigPODWeakPtr<CReplicatedEntityView> pRepView,
		const CCigDynamicBitSet<128>& dirtyVariables);
	void SyncCommandForEntity(
		sc::external::services::entitygraph::v1::SyncCommand* pCmd,
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView,
		EntityId rootEntityId);
	void SyncParent(
		sc::external::services::entitygraph::v1::SyncCommand_Body* pCmd,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void SyncLocation(
		sc::external::services::entitygraph::v1::SyncCommandEntityProperties* pCmd,
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
		uint16_t dirtyFlags);
	void SyncPartialSnapshot(
		sc::external::services::entitygraph::v1::SyncCommand_Body* pCmd,
		CigPODWeakPtr<CReplicatedEntityView> pRepView,
		uint32_t version);
	template <typename TBitSet>
	void SetSnapshotData(
		sc::external::services::entitygraph::v1::EntitySnapshot& snapshot,
		const CSerializedEntityLayout& layout,
		const TBitSet& bitSet,
		ESerializedVariableFilterFlags passFilter);
	void AddToResendList(
		const SRequestId& requestId,
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView,
		uint16_t dirtyFlags,
		bool bQueueFull);
	void QueueResendTimer(const SRequestId& requestId);
	void AddHierarchyNotification(
		sc::external::services::entitygraph::v1::NotificationBehavior* pNotificationBehavior,
		EntityId entityId);
	void SendZoneHostsQueryRequest(
		EntityId rootEntityId,
		bool bExcludeRoot,
		std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext);
	void SendStreamingGroupQueryRequest(
		EntityId rootEntityId,
		std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext);
	void RunResponseQueueProcessor();
	void ProcessQueryResponse(std::shared_ptr<SQueryResponse>&& pResponse);

	template <typename TRequest, typename TPrepareFunc>
	void SendAsyncRequest(TRequest&& entityGraphRequest, TPrepareFunc pPrepareFunc);

	template <typename TQuery, typename TPrepareFunc>
	void SendAsyncStreamingRequest(TQuery&& entityGraphRequest, TPrepareFunc pPrepareFunc);

	const SEntityGraphConfig* m_config = nullptr;
	CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>* m_client = nullptr;
	CReplicationViewEntityGraph* m_view = nullptr;
	std::unique_ptr<CAsyncStreamWriter<
		sc::internal::services::entitygraph::v1::EntityGraphService,
		SStreamWriterDesc<BidirectionalStreamDesc<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>>>> m_pStreamWriter;
	_smart_ptr<SStreamResponseReaderWriterContext<
		sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
		sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>> m_pStream;
	CFunctorQueue m_completeRequestQueue;
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions> m_unstowSubscription;
	SMutationSlidingWindow m_mutationSlidingWindow;
	CLeakyBucket m_writeBucket;
	CEntityGraphRateLimiter m_rateLimiter;
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions> m_hierarchySubscription;
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions> m_crossShardStowSubscription;
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions> m_foreignStowSubscription;
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions> m_entityOwnershipChangeSubscription;
	std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>> m_stowBatches;
	LockedDeque<STransmutationBatch<SEntityGraphServiceRequest_Batched<SEntityGraphServiceRequest_Stow>>> m_completeStows;
	LockedDeque<SEntityGraphServiceRequest_Bury> m_completeBuries;
	CNetTimer m_timer;
	std::unordered_map<EntityId, SResendableRequest> m_inflightTrackedUpdates;
	CIGCriticalSection m_inflightTrackedUpdatesLock;
	std::atomic<int> m_nActiveGrpcQueries{ 0 };
	CIGCriticalSection m_mutationAcknowledgmentQueueLock;
	std::queue<SQueuedMutationAcknowledgment> m_mutationAcknowledgmentQueue;
	SEntityGraphServiceStats m_egsStats;
	SQueryResponseQueue m_queryResponseQueue;
	cig::eg::CStats m_stats;
};
