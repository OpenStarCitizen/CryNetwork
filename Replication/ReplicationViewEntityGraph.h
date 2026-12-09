#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <vector>
#include <EASTL/span.h>

#include <CryCore/Containers/ThreadSafeCircularBuffer.h>
#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>

#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationView.h"

class CEntityGraphService;
class CReplicatedEntityView;
struct ICompletionQueueProvider;
struct IReplicationModel;
struct SInventoryId;

namespace sc::internal::services::entitygraph::v1
{
	class EntityGraphService;
}

template <typename TService>
struct CAsyncClient;

class CReplicationViewEntityGraph : public CReplicationView
{
public:
	struct CEntityIdRingBuffer
	{
		void Resize(size_t newSize);

		uint64_t m_index = 0;
		std::vector<EntityId> m_buffer;
	};

	static std::shared_ptr<CReplicationViewEntityGraph> Create(IReplicationModel* pReplicationModel)
	{
		return std::shared_ptr<CReplicationViewEntityGraph>(new CReplicationViewEntityGraph(pReplicationModel), &CReplicationView::ReplicationViewDeleter);
	}

	virtual unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	virtual unsigned int GetReplicationViewEvents() const override;
	virtual CigResult<EContextEstablisherTickResult, SDisconnectionInfo> TickEstablisher() override;
	virtual void ScheduleWriteMessages() override;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;
	virtual bool Unbind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities) override;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest) override;
	virtual void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) override;
	virtual void OnExternalEntityRemoval(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities) override;
	virtual void SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities, bool bAuthority) override;
	virtual void RequestViewSyncForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t flags) override;

	void Stow(EntityId rootEntityId, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest);
	void StowFailed(EntityId rootEntity, const SStowRequest& request, const char* reason);
	void ProcessEntityGraphResponse();
	void PullRootUnstreamables(CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult);
	void PullZoneHosts(const std::vector<EntityId>& zoneHosts, CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult);
	void PullActivatedSubTree(EntityId entityId, const SInventoryId& inventoryId);
	void CreateActivationListener();

	CEntityGraphService* GetEntityGraphService() const { return m_pEntityGraphService.get(); }
	CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>* GetEntityGraphClient() const { return m_pEntityGraphClient.get(); }

protected:
	virtual void ClearAllState() override;

private:
	explicit CReplicationViewEntityGraph(IReplicationModel* pReplicationModel);
	virtual ~CReplicationViewEntityGraph() override = default;

	void ProcessAcks();
	void WriteMessages();
	void ProcessStowCrossShard(EntityId entityId);
	void MarkEntityDirty(CigPODWeakPtr<CReplicatedEntityView> pRepEntView);

	std::shared_ptr<ICompletionQueueProvider> m_pCompletionQueue;
	std::unique_ptr<CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>> m_pEntityGraphClient;
	unsigned int m_nextBatchId;
	std::unique_ptr<CEntityGraphService> m_pEntityGraphService;
	bool m_bWrite;
	std::array<CThreadSafeCircularBuffer<CigPODWeakPtr<CReplicatedEntityView>>, 3> m_priorityBuckets;
	uint8_t m_priorityBucketIndex;
	unsigned int m_priorityBucketSharesRemaining;
	CEntityIdRingBuffer m_recentlyRemovedEntities;
};
