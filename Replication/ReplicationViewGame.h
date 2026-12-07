#pragma once

#include <cstdint>
#include <memory>
#include <vector>
#include <EASTL/span.h>

#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>

#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationView.h"

class CBitStream;
struct CryGUID;
struct IReplicationModel;

class CReplicationViewGame : public CReplicationView
{
public:
	static std::shared_ptr<CReplicationViewGame> Create(IReplicationModel* pReplicationModel, bool bBindAllEntities);

	virtual unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	virtual unsigned int GetReplicationViewEvents() const override;
	virtual SNetworkNodeId GetRemoteNetworkNodeId() const override;
	virtual EntityId GetClientPlayerEntityId() const override;
	virtual void SendGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromEntityId, CBitStream& stream) override;
	virtual void SendGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CBitStream& stream) override;
	virtual void SendGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CBitStream& stream) override;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest) override;
	virtual void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) override;
	virtual void SendTokenEvent(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenEventParams& eventParams) override;
	virtual void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities, bool bHasAuthority) override;
	virtual void SendTeleportCompleteNotification(SEntityTeleportResult&& result) override;
	virtual void SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble) override;
	virtual void SendStreamingBubbleRemove(const CryGUID& bubbleId) override;

private:
	CReplicationViewGame(IReplicationModel* pReplicationModel, bool bBindAllEntities);
	virtual ~CReplicationViewGame() override = default;

	const bool m_bindAllEntities;
	unsigned int m_nextBatchId = 0;
};
