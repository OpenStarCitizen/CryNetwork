#pragma once

#include <cstdint>
#include <memory>
#include <vector>
#include <EASTL/span.h>
#include <EASTL/string_view.h>

class CBitStream;
class CReplicatedEntity;
class EntityId;
struct CryGUID;
struct SActiveStreamingBubble;
struct SConnectionId;
struct SDebugServerInfo;
struct SDisconnectionInfo;
struct SEntityTeleportParams;
struct SEntityTeleportResult;
struct SLoadCostReport;
struct SNetworkNodeId;
struct SRemoteMethodCall;
struct SSpawnResolutionRequest;
struct SSpawnResolutionResult;
struct SStowRequest;
struct STokenEventParams;
struct STokenRequestParams;

enum class EContextEstablisherTickResult : uint8_t;
enum class EContextViewState : uint8_t;
enum class EHostType;
enum class EPlayerInstanceSlot;

struct IReplicationView : public std::enable_shared_from_this<IReplicationView>
{
	virtual ~IReplicationView() = default;

	virtual unsigned int GetReplicationViewEvents() const = 0;
	virtual unsigned int GetReplicationViewEvents(EContextViewState state) const = 0;
	virtual const char* GetName() const = 0;
	virtual bool IsDying() const = 0;
	virtual SNetworkNodeId GetRemoteNetworkNodeId() const = 0;
	virtual EHostType GetRemoteHostType() const = 0;
	virtual const SConnectionId& GetConnectionId() const = 0;
	virtual const char* GetUnitClaimLabel() const = 0;
	virtual EntityId GetClientPlayerEntityId() const = 0;
	virtual const SDebugServerInfo& GetDebugServerInfo() const = 0;
	virtual const char* GetProcessName() const = 0;
	virtual float GetStreamingBias(const SLoadCostReport& report) const = 0;
	virtual CigResult<EContextEstablisherTickResult, SDisconnectionInfo> TickEstablisher() = 0;
	virtual bool IsReadyForAuthority(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const = 0;
	virtual void OnModelChangedState(EContextViewState state) = 0;
	virtual void Disconnect(SDisconnectionInfo&& info) = 0;
	virtual void ScheduleWriteMessages() = 0;
	virtual void SendGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromEntityId, CBitStream& stream) = 0;
	virtual void SendGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CBitStream& stream) = 0;
	virtual void SendGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CBitStream& stream) = 0;
	virtual void SendForceRebindEntity(EntityId entityId) = 0;
	virtual void SendDebugServerInfo(const SDebugServerInfo& info) = 0;
	virtual void SendDebugAuthorityChangeInfo(const eastl::string_view& info) = 0;
	virtual void SendReleasePlayerFromShard(EntityId entityId, const SDisconnectionInfo& info, const std::vector<SStowRequest>& stowRequests) = 0;
	virtual bool Bind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities) = 0;
	virtual bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) = 0;
	virtual bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) = 0;
	virtual bool Unbind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities) = 0;
	virtual bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches) = 0;
	virtual bool BindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual bool UnbindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& request) = 0;
	virtual void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) = 0;
	virtual void SendStowRequest(EntityId entityId, SStowRequest&& request) = 0;
	virtual void SendBuryRequest(EntityId entityId) = 0;
	virtual void SendBindIndependentlyStreamableEntityToPlayer(EntityId entityId, EntityId playerId) = 0;
	virtual void SendUnbindIndependentlyStreamableEntityFromPlayer(EntityId entityId, EntityId playerId) = 0;
	virtual void OnExternalEntityRemoval(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities) = 0;
	virtual void NetDumpView(unsigned int flags, const eastl::span<EntityId>& entityIds) const = 0;
	virtual void NetDumpSerializedVariableStats(const eastl::span<EntityId>& entityIds) const = 0;
	virtual void NetDumpReplicatedEntityClassTotals() const = 0;
	virtual void SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call, SNetworkNodeId nodeId) = 0;
	virtual void SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call) = 0;
	virtual void SendRemoteMethodCallResponse(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call, SNetworkNodeId nodeId) = 0;
	virtual void SendTokenRequest(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& params) = 0;
	virtual void SendTokenRelease(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t tokenId) = 0;
	virtual void SendTokenEvent(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenEventParams& params) = 0;
	virtual void SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void SendEntityLayoutConfirmed(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void SendEntityLayoutFinal(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void SendEntityLayoutMismatch(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void SendEntityLayoutCompareAndDisconnect(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities, bool bAuthority) = 0;
	virtual void SendPlayerInstanceId(EntityId playerEntityId, EPlayerInstanceSlot slot, EntityId instanceId) = 0;
	virtual void RequestViewSyncForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t flags) = 0;
	virtual void SendTeleportEntity(const SEntityTeleportParams& params) = 0;
	virtual void SendTeleportCompleteNotification(SEntityTeleportResult&& result) = 0;
	virtual bool IsLocalStateAtOrBeyond(EContextViewState state) const = 0;
	virtual void SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble) = 0;
	virtual void SendStreamingBubbleUpdate(const SActiveStreamingBubble& bubble) = 0;
	virtual void SendStreamingBubbleRemove(const CryGUID& bubbleId) = 0;
	virtual void SendUpdateBubbleCreate(const SActiveStreamingBubble& bubble) = 0;
	virtual void SendUpdateBubbleRemove(const CryGUID& bubbleId) = 0;
	virtual void SendLocationResolutionRequest(const SSpawnResolutionRequest& request) = 0;
	virtual void SendLocationResolutionCancellation(const CryGUID& requestId) = 0;
	virtual void SendLocationResolutionResult(const CryGUID& requestId, SSpawnResolutionResult&& result) = 0;
	virtual void SendBlockGameSimulationPause() = 0;
	virtual void SendBlockGameSimulationResume() = 0;
};
