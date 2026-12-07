#pragma once

#include <cstdint>
#include <memory>
#include <vector>
#include <EASTL/span.h>
#include <EASTL/vector.h>

#include "CigFixedSizeFunction.h"
#include "CigResult.h"
#include "CryEntitySystem/IEntity.h"
#include "CryString/CryString.h"
#include "Memory/CigPODWeakPtr.h"
#include "Platform/CryTimeValue.h"
#include "Replication/ReplicationDefs.h"

class CGameContextProxy;
class CReplicatedEntity;
class CSerializedEntityLayout;
class CSerializedStreamReader;
class CSpawnResolutionClient;
class CSpawnResolutionNetworkBridge;
struct CryGUID;
struct IReplicationView;
struct SActiveStreamingBubble;
struct SConnectionId;
struct SDebugServerInfo;
struct SDisconnectionInfo;
struct SEntityTeleportParams;
struct SEntityTeleportResult;
struct SInventoryId;
struct SNetEntitySignature;
struct SNetworkNodeId;
struct SRemoteMethodCall;
struct SReplicatedOwnership;
struct SRequestTokenSuccess;
struct SSpawnResolutionRequest;
struct SStowRequest;
struct STokenEventParams;
struct STokenRequestParams;
enum class ERequestTokenFailure;

namespace IContextEstablishTask
{
	enum class EResult;
}

class IReplicationModel
{
public:
	enum class EBindIndependentlyStreamableResult
	{
		Success = 0,
		EntityMissing = 1,
		EntityOrphaned = 2,
		EntityNotIndependentlyStreamable = 3,
	};

	virtual ~IReplicationModel() = default;

	virtual EHostType GetLocalHostType() const = 0;
	virtual CGameContextProxy* GetGameContextProxy() const = 0;
	virtual CSpawnResolutionNetworkBridge* GetSpawnResolutionNetworkBridge() const = 0;
	virtual CSpawnResolutionClient* GetSpawnResolutionClient() const = 0;
	virtual bool IsBindCullingEnabled() const = 0;
	virtual void OnDisconnection(const SDisconnectionInfo& disconnectionInfo) = 0;
	virtual void ChangeSubscription(std::shared_ptr<IReplicationView> pListener, unsigned int events) = 0;
	virtual void Unsubscribe(std::shared_ptr<IReplicationView> pListener) = 0;
	virtual CigPODWeakPtr<const CReplicatedEntity> ExternalGetReplicatedEntity(EntityId entityId) const = 0;
	virtual CigPODWeakPtr<const CReplicatedEntity> ExternalGetRootReplicatedEntity() const = 0;
	virtual bool HasReplicatedEntity(EntityId entityId) const = 0;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindRootUnstreamables(IReplicationView* pListener, bool excludeServerOnly) = 0;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindSolarSystemRoot(IReplicationView* pListener, bool excludeServerOnly) = 0;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindSolarSystemUnstreamables(IReplicationView* pView, bool excludeServerOnly) = 0;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindAllStreamableEntities(IReplicationView* pListener, bool excludeServerOnly) = 0;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindAlwaysStreamedInEntities(IReplicationView* pListener, bool excludeServerOnly) = 0;
	virtual bool GatherSolarSystemRoots(std::vector<EntityId>& outRoots) const = 0;
	virtual void RecvBindBatchBegin(unsigned int batchId, const SConnectionId& connectionId) = 0;
	virtual CigResult<CigPODWeakPtr<const CReplicatedEntity>, SDisconnectionInfo> RecvBindBatchAddBind(IReplicationView* pSourceView, EntityId entityId, unsigned int batchId, CSerializedStreamReader& reader) = 0;
	virtual void RecvBindBatchWaitingForAsyncSpawns(unsigned int batchId, const SConnectionId& connectionId) = 0;
	virtual void RecvBindBatchAsyncSpawnsCompleted(std::shared_ptr<IReplicationView> pSourceView, CigPODWeakPtr<const CReplicatedEntity> pReplicationRoot) = 0;
	virtual bool RecvBindBatchAsyncSpawnsVerifyLayout(const EHostType hostType, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt) = 0;
	virtual void RecvBindBatchEnd(unsigned int batchId, const SConnectionId& connectionId) = 0;
	virtual void OnBindBatchCancel(unsigned int batchId, const SConnectionId& connectionId) = 0;
	virtual void RecvUnbindBatch(unsigned int batchId, const SConnectionId& connectionId, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& constEntitiesToUnbind) = 0;
	virtual void RecvChangeAuthorityBatch(std::shared_ptr<IReplicationView> pSourceView, bool shouldHaveAuthority, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicationRootsToChangeAuthority) = 0;
	virtual void RecvRemoteMethodCall(IReplicationView* pSourceView, SNetworkNodeId fromNodeId, SNetworkNodeId toNodeId, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, SRemoteMethodCall&& remoteCall) = 0;
	virtual CigResult<SRequestTokenSuccess, ERequestTokenFailure> RecvTokenRequest(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& requestParams) = 0;
	virtual void RecvTokenRelease(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t tokenId) = 0;
	virtual void RecvTokenEvent(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, const STokenEventParams& eventParams) = 0;
	virtual void OnTokensAbandoned(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void RecvEntitySnapshotUpdate(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, CSerializedStreamReader& reader, const bool isFlush) = 0;
	virtual ERecvLayoutChangeResult RecvEntityLayoutChange(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, const SNetEntitySignature& signature, CSerializedEntityLayout&& layout) = 0;
	virtual void RecvEntityLayoutConfirmed(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, unsigned int layoutHash) = 0;
	virtual bool RecvEntityLayoutFinal(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, unsigned int newLayoutHash) = 0;
	virtual void RecvBuryRequest(EntityId entityId) = 0;
	virtual void RecvStowRequest(EntityId entityId, SStowRequest&& stowRequest) = 0;
	virtual EBindIndependentlyStreamableResult RecvBindIndependentlyStreamableEntityToPlayer(EntityId entityId, EntityId playerId) = 0;
	virtual void RecvUnbindIndependentlyStreamableEntityFromPlayer(EntityId entityId, EntityId playerId) = 0;
	virtual void RecvTeleportEntity(std::shared_ptr<IReplicationView> pSourceView, SEntityTeleportParams&& params) = 0;
	virtual void RecvTeleportCompleteNotification(SEntityTeleportResult&& result) = 0;
	virtual void RecvBubbleCreate(SActiveStreamingBubble&& bubble, std::weak_ptr<IReplicationView> pViewWeak) = 0;
	virtual void RecvBubbleUpdate(SActiveStreamingBubble&& bubble) = 0;
	virtual void RecvBubbleRemove(CryGUID&& bubbleId) = 0;
	virtual void RecvPlayerInstanceId(const EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId) = 0;
	virtual void OnNotifyCrossShardStow(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) = 0;
	virtual void RecvForeignStow(const eastl::span<EntityId>& entityIds) = 0;
	virtual void RecvEntityOwnershipUpdate(IReplicationView* pSourceView, EntityId entityId, const SReplicatedOwnership& ownership) = 0;
	virtual void RecvDebugForceRebindEntity(EntityId entityId, std::weak_ptr<IReplicationView> pOriginatingView) = 0;
	virtual void RecvDebugServerInfo(IReplicationView* pSourceView, const SDebugServerInfo& serverInfo) = 0;
	virtual void RecvDebugAuthorityChangeInfo(IReplicationView* pSourceView, CryStringT<char>&& authorityProcessName) = 0;
	virtual void RecvGameContextInfo(const char* levelName, const char* gameRules) = 0;
	virtual void RelayGameNetMsgToServer(IReplicationView* pSourceView, CSerializedStreamReader& reader) = 0;
	virtual void RelayGameNetMsgToClient(IReplicationView* pSourceView, const SNetworkNodeId& toNodeId, CSerializedStreamReader& reader) = 0;
	virtual void RelayGameNetMsgBroadcast(IReplicationView* pSourceView, CSerializedStreamReader& reader) = 0;
	virtual void RecvGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromPlayerId, CSerializedStreamReader& reader) = 0;
	virtual void RecvGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CSerializedStreamReader& reader) = 0;
	virtual void RecvGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CSerializedStreamReader& reader) = 0;
	virtual void RecvReleasePlayerFromShard(EntityId playerId, SDisconnectionInfo&& disconnection, const eastl::span<SStowRequest>& stowRequests) = 0;
	virtual void RecvLoadBalancingScore(std::shared_ptr<IReplicationView> pSourceView, float loadBalancingScore) = 0;
	virtual std::weak_ptr<IReplicationView> SendLocationResolutionRequest(const SSpawnResolutionRequest& requestData) = 0;
	virtual void AssignAuthorityPostBind(std::shared_ptr<IReplicationView> pSourceView, CigPODWeakPtr<const CReplicatedEntity> pReplicationRoot) = 0;
	virtual void Create(eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& entities, const SInventoryId& inventoryId) = 0;
	virtual void QueueTimer(const CTimeValue delay, CigFixedSizeFunction<192, 0, void(CTimeValue)>&& callback) = 0;
	virtual void SendBlockGameSimulationPause(CigPODWeakPtr<const CReplicatedEntity> pPlayerRepEnt) = 0;
	virtual void RecvBlockGameSimulation(bool shouldBlock) = 0;
	virtual void NetDumpSerializedVariableStats(const eastl::span<EntityId>& entityIds) const = 0;
	virtual void OnClientReadyToRequestESSBindings(EntityId playerEntity) = 0;
	virtual EMeshReadyState IsMeshReadyForPlayer(EntityId playerEntityId) const = 0;
	virtual CigOptionalErrorResult<SDisconnectionInfo> OnViewConnected(std::shared_ptr<IReplicationView> pSourceView) = 0;
	virtual void OnViewFirstBind(std::shared_ptr<IReplicationView> pSourceView) = 0;
	virtual void OnViewLastUnbind(std::shared_ptr<IReplicationView> pSourceView) = 0;
};
