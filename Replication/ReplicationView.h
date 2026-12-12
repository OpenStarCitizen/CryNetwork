#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>
#include <EASTL/allocator.h>
#include <EASTL/functional.h>
#include <EASTL/span.h>
#include <EASTL/string_view.h>
#include <EASTL/vector_set.h>

#include <CryCore/Containers/phmap_adapter.h>
#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryCore/Memory/TempAllocator.h>
#include <CryCore/String/CryString.h>
#include <CryExtension/CryGUID.h>
#include <CrySystem/TimeValue.h>

#include "Replication/ContextEstablisher.h"
#include "Replication/IReplicationView.h"
#include "Replication/ReplicationDefs.h"

class CReplicatedEntityView;
class IReplicationModel;

class CReplicationView : public IReplicationView
{
public:
	struct SMurmurHash3Finalizer
	{
		size_t operator()(const EntityId& id) const
		{
			uint64_t k = id.GetValue();
			k ^= k >> 33;
			k *= 0xFF51AFD7ED558CCDULL;
			k ^= k >> 33;
			k *= 0xC4CEB9FE1A85EC53ULL;
			k ^= k >> 33;
			return static_cast<size_t>(k);
		}
	};

	virtual const char* GetName() const override;
	virtual bool IsDying() const override;
	virtual SNetworkNodeId GetRemoteNetworkNodeId() const override;
	virtual EHostType GetRemoteHostType() const override;
	virtual const SConnectionId& GetConnectionId() const override;
	virtual const char* GetUnitClaimLabel() const override;
	virtual EntityId GetClientPlayerEntityId() const override;
	virtual const SDebugServerInfo& GetDebugServerInfo() const override;
	virtual const char* GetProcessName() const override;
	float GetStreamingBias(const SLoadCostReport& report) const override;
	virtual CigResult<EContextEstablisherTickResult, SDisconnectionInfo> TickEstablisher() override;
	virtual bool IsReadyForAuthority(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const override;
	virtual void OnModelChangedState(EContextViewState state) override;
	virtual void Disconnect(SDisconnectionInfo&& info) override;
	virtual void ScheduleWriteMessages() override;
	virtual void SendGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromEntityId, CBitStream& stream) override;
	virtual void SendGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CBitStream& stream) override;
	virtual void SendGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CBitStream& stream) override;
	virtual void SendForceRebindEntity(EntityId entityId) override;
	virtual void SendDebugServerInfo(const SDebugServerInfo& info) override;
	virtual void SendDebugAuthorityChangeInfo(const eastl::string_view& info) override;
	virtual void SendReleasePlayerFromShard(EntityId entityId, const SDisconnectionInfo& info, const std::vector<SStowRequest>& stowRequests) override;
	virtual bool Bind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entitiesToBind) override;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool Unbind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entitiesToUnbind) override;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) override;
	virtual bool BindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual bool UnbindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendStowRequest(EntityId entityId, SStowRequest&& request) override;
	virtual void SendBuryRequest(EntityId entityId) override;
	virtual void SendBindIndependentlyStreamableEntityToPlayer(EntityId entityId, EntityId playerId) override;
	virtual void SendUnbindIndependentlyStreamableEntityFromPlayer(EntityId entityId, EntityId playerId) override;
	virtual void OnExternalEntityRemoval(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities) override;
	virtual void NetDumpView(unsigned int flags, const eastl::span<EntityId>& filterEntityIds) const override;
	virtual void NetDumpSerializedVariableStats(const eastl::span<EntityId>& filterEntityIds) const override;
	virtual void NetDumpReplicatedEntityClassTotals() const override;
	virtual void SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call, SNetworkNodeId nodeId) override;
	virtual void SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call) override;
	virtual void SendRemoteMethodCallResponse(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call, SNetworkNodeId nodeId) override;
	virtual void SendTokenRequest(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& params) override;
	virtual void SendTokenRelease(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t tokenId) override;
	virtual void SendTokenEvent(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenEventParams& params) override;
	virtual void SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendEntityLayoutConfirmed(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendEntityLayoutFinal(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendEntityLayoutMismatch(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendEntityLayoutCompareAndDisconnect(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void SendPlayerInstanceId(EntityId playerEntityId, EPlayerInstanceSlot slot, EntityId instanceId) override;
	virtual void RequestViewSyncForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t flags) override;
	virtual void SendTeleportEntity(const SEntityTeleportParams& params) override;
	virtual void SendTeleportCompleteNotification(SEntityTeleportResult&& result) override;
	virtual bool IsLocalStateAtOrBeyond(EContextViewState state) const override;
	virtual void SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble) override;
	virtual void SendStreamingBubbleUpdate(const SActiveStreamingBubble& bubble) override;
	virtual void SendStreamingBubbleRemove(const CryGUID& bubbleId) override;
	virtual void SendUpdateBubbleCreate(const SActiveStreamingBubble& bubble) override;
	virtual void SendUpdateBubbleRemove(const CryGUID& bubbleId) override;
	virtual void SendLocationResolutionRequest(const SSpawnResolutionRequest& request) override;
	virtual void SendLocationResolutionCancellation(const CryGUID& requestId) override;
	virtual void SendLocationResolutionResult(const CryGUID& requestId, SSpawnResolutionResult&& result) override;
	virtual void SendBlockGameSimulationPause() override;
	virtual void SendBlockGameSimulationResume() override;

	virtual void NotifyModelOfStateChange(EContextViewState state);

	void SetSchedulerPhaseMask(unsigned int mask) { m_schedulerPhaseMask = mask; }
	unsigned int GetSchedulerPhaseMask() const { return m_schedulerPhaseMask; }
	EContextViewState GetLocalState() const { return m_localState; }
	EContextViewState GetModelState() const { return m_modelState; }
	IReplicationModel* GetReplicationModel() const { return m_pReplicationModel; }

protected:
	CReplicationView(CryStringT<char>&& name, IReplicationModel* pReplicationModel, SConnectionId connectionId);
	virtual ~CReplicationView() override;

	static void ReplicationViewDeleter(IReplicationView* pView);

	virtual void ClearAllState();
	virtual void DisconnectImpl(SDisconnectionInfo&& info);

	void UnregisterFromModel(EDisconnectionCause disconnectionCause);

	CigPODWeakPtr<CReplicatedEntityView> CreateEntityView(CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void DestroyEntityView(CigPODWeakPtr<CReplicatedEntityView> pRepEntView);

	CigPODWeakPtr<CReplicatedEntityView> GetReplicatedEntityView(EntityId entityId) const
	{
		cig::phmap_adapter::flat_hash_map<EntityId, CigPODWeakPtr<CReplicatedEntityView>, SMurmurHash3Finalizer, cig::equal_to<EntityId>, eastl::allocator>::const_iterator it = m_repEntViewPtrList.find(entityId);
		if (it == m_repEntViewPtrList.end())
		{
			return CigPODWeakPtr<CReplicatedEntityView>();
		}
		return it->second;
	}

	CigPODWeakPtr<CReplicatedEntityView> GetReplicatedEntityView(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
	{
		if (!pRepEnt.IsValid())
		{
			return CigPODWeakPtr<CReplicatedEntityView>();
		}
		return GetReplicatedEntityView(pRepEnt->GetEntityId());
	}

	using TRepEntViewPtrList = cig::phmap_adapter::flat_hash_map<EntityId, CigPODWeakPtr<CReplicatedEntityView>, SMurmurHash3Finalizer, cig::equal_to<EntityId>, eastl::allocator>;

	friend class CReplicatedEntityView;
	uint32_t m_fullyBoundCount = 0;
	TRepEntViewPtrList m_repEntViewPtrList;
	const SConnectionId m_connectionId;
	const CryStringT<char> m_name;
	const CTimeValue m_initTime;
	bool m_bDead;
	CContextEstablisherPtr m_pEstablisher;
	EContextViewState m_localState;
	EContextViewState m_modelState;
	eastl::vector_set<CryGUID, cig::less<CryGUID>, eastl::allocator, eastl::vector<CryGUID, eastl::allocator>> m_ownedBubbleIds;
	uint64_t m_streamablesBoundCount;
	IReplicationModel* m_pReplicationModel;
	std::atomic<unsigned int> m_schedulerPhaseMask;
};
