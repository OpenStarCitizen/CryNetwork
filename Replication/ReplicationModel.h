#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>
#include <EASTL/fixed_vector.h>
#include <EASTL/span.h>
#include <EASTL/vector.h>

#include "IReplicationModel.h"
#include "Utils/FunctorQueue.h"
#include "Utils/NetTimer.h"
#include "Replication/ReplicatedEntityLookupIdManager.h"
#include "Replication/EntityPtrsByEntityId.h"

struct SReplicationModelConfig;
struct IGameContext;
struct IReplicationView;
struct ISelectiveOCStreamingManager;
struct SConnectionId;
struct SDisconnectionInfo;
struct SInventoryId;
struct SNetworkBindParams;
struct SNetworkNodeId;
struct SRemoteMethodCall;
struct STokenRequestParams;
struct STokenEventParams;
struct SRequestTokenSuccess;
enum class ERequestTokenFailure;
struct SNetEntitySignature;
struct SStowRequest;
struct SEntityTeleportParams;
struct SEntityTeleportResult;
struct SActiveStreamingBubble;
struct SCachedStreamingBubble;
struct SReplicatedOwnership;
struct SDebugServerInfo;
struct SSpawnResolutionRequest;
struct SAutoStowPolicy;
struct SStatusBufferEntry;
struct CryGUID;
enum class EHostType;
enum class EContextViewState : uint8_t;
enum class EPlayerInstanceSlot;
enum class ERecvLayoutChangeResult;
enum class EGameNetMsgSendMode;
enum class EMeshReadyState;
namespace JobManager { enum class EBatchID; }

class CContextEstablisher;
class CDGSAssignmentManager;
class CDGSManager;
class CEntityComponentNetworkPtrWrapper;
class CEntitySubscriptionServiceClient;
class CGameContextProxy;
class CLoadCostCalculator;
class CMissionServiceClient;
class CReplicatedEntity;
class CReplicationViewEditor;
class CReplicationViewEntityGraph;
class CReplicationViewNetworkedDummy;
class CSelectiveOCStreamingManager;
class CSerializedBuffer;
class CSerializedEntityLayout;
class CSerializedStreamReader;
class CSpawnResolutionClient;
class CSpawnResolutionNetworkBridge;
class CStarHashService;
class CStreamingBubbleManager;
class CTerritoryManager;
class CTerritoryManagerLegacy;

struct SStreamingGroupRootInfo
{
	int m_parentStreamingGroupIndex;
	int m_firstChildStreamingGroupIndex;
	int m_nextSiblingStreamingGroupIndex;
	unsigned int m_numEntities;
	CigPODWeakPtr<CReplicatedEntity> m_pReplicatedEntity;
};

using TStreamingGroupRoots = std::vector<SStreamingGroupRootInfo>;

struct alignas(8) SStreamingGroupRootCacheReadInfo
{
	std::vector<CigPODWeakPtr<CReplicatedEntity>> m_bindingEntities;
	std::vector<std::vector<uint64_t>> m_entityBatches;
	CTimeValue m_totalWorkTime;
	unsigned int m_lastStreamingGroupRootIndex;
	int m_lastParentStreamingGroupIndex;
	uint8_t m_numFrames;
};

struct SStreamingGroupRootCache
{
	SStreamingGroupRootCache();

	std::vector<SStreamingGroupRootInfo> m_unstreamableStreamingGroupRoots;
	SStreamingGroupRootCacheReadInfo m_readInfo[1024];
	CTimeValue m_readTimeslice;
};

class alignas(64) CReplicationModel : public IReplicationModel
{
public:
	enum class EAuthorityChangeBehavior : int8_t
	{
		ParentChangeUpdate = 0,
		AuthorityGroupUpdate = 1,
		ReplicationGroupUpdate = 2,
	};

	struct SSubscription
	{
		unsigned int events;
		std::shared_ptr<IReplicationView> pListener;
	};

	struct SReplicatedEntityWeakPtrHash
	{
		size_t operator()(const CigPODWeakPtr<CReplicatedEntity>& ptr) const
		{
			if (!ptr.IsValid())
			{
				return 0;
			}
			uint64_t val = *reinterpret_cast<const uint64_t*>(ptr.Get());
			val ^= val >> 33;
			val *= 0xFF51AFD7ED558CCDULL;
			val ^= val >> 33;
			val *= 0xC4CEB9FE1A85EC53ULL;
			val ^= val >> 33;
			return static_cast<size_t>(val);
		}
	};

	struct SOrphanRejectionInfo
	{
		CigPODWeakPtr<CReplicatedEntity> m_pOrphanRepEnt;
		SInventoryId m_inventoryId;
	};

	struct SAbandonedTokens
	{
		SNetworkNodeId m_nodeId;
		CigPODWeakPtr<const CReplicatedEntity> m_pRepEnt;
	};

	struct alignas(32) SReplicatedEntityPropertiesBitsProfiling
	{
		unsigned int m_flags;
		unsigned int m_orientation;
		unsigned int m_pos;
		unsigned int m_scale;
		unsigned int m_parentId;
		unsigned int m_parentAttachId;
		unsigned int m_replicatedTags;
		unsigned int m_bIsStreamingGroupRoot;
		unsigned int m_streamingGroupRadius;
		unsigned int m_variables;
	};

	struct alignas(8) SStarHashsableStackEntry
	{
		CigPODWeakPtr<CReplicatedEntity> m_pStarHashsable;
		bool m_radiusModified;
	};

	struct SStowBuryDestroyListContext
	{
		CigPODWeakPtr<CReplicatedEntity> pRootRepEnt;
		unsigned int m_index;
		unsigned int m_size;
	};

	struct SQueuedViewBindChange
	{
		CigPODWeakPtr<CReplicatedEntity> m_pReplicatedEntity;
		CCigBitSet<1024> m_desiredViewBinds;
	};

	CReplicationModel(IGameContext* pGameContext, unsigned int flags);
	virtual ~CReplicationModel() override;

	virtual EHostType GetLocalHostType() const override;
	virtual CGameContextProxy* GetGameContextProxy() const override { return m_pGameContextProxy.get(); }
	virtual CSpawnResolutionNetworkBridge* GetSpawnResolutionNetworkBridge() const override { return m_pSpawnResolutionBridge.get(); }
	virtual CSpawnResolutionClient* GetSpawnResolutionClient() const override { return m_pSpawnResolutionClient.get(); }
	virtual bool IsBindCullingEnabled() const override;
	virtual void OnDisconnection(const SDisconnectionInfo& disconnectionInfo) override;
	virtual void ChangeSubscription(std::shared_ptr<IReplicationView> pListener, unsigned int events) override;
	virtual void Unsubscribe(std::shared_ptr<IReplicationView> pListener) override;
	virtual CigPODWeakPtr<const CReplicatedEntity> ExternalGetReplicatedEntity(EntityId entityId) const override;
	virtual CigPODWeakPtr<const CReplicatedEntity> ExternalGetRootReplicatedEntity() const override;
	virtual bool HasReplicatedEntity(EntityId entityId) const override;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindRootUnstreamables(IReplicationView* pListener, bool excludeServerOnly) override;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindSolarSystemRoot(IReplicationView* pListener, bool excludeServerOnly) override;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindSolarSystemUnstreamables(IReplicationView* pView, bool excludeServerOnly) override;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindAllStreamableEntities(IReplicationView* pListener, bool excludeServerOnly) override;
	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> ViewBindAlwaysStreamedInEntities(IReplicationView* pListener, bool excludeServerOnly) override;
	virtual bool GatherSolarSystemRoots(std::vector<EntityId>& outRoots) const override;
	virtual void RecvBindBatchBegin(unsigned int batchId, const SConnectionId& connectionId) override;
	virtual CigResult<CigPODWeakPtr<const CReplicatedEntity>, SDisconnectionInfo> RecvBindBatchAddBind(IReplicationView* pSourceView, EntityId entityId, unsigned int batchId, CSerializedStreamReader& reader) override;
	virtual void RecvBindBatchWaitingForAsyncSpawns(unsigned int batchId, const SConnectionId& connectionId) override;
	virtual void RecvBindBatchAsyncSpawnsCompleted(std::shared_ptr<IReplicationView> pSourceView, CigPODWeakPtr<const CReplicatedEntity> pReplicationRoot) override;
	virtual bool RecvBindBatchAsyncSpawnsVerifyLayout(const EHostType hostType, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt) override;
	virtual void RecvBindBatchEnd(unsigned int batchId, const SConnectionId& connectionId) override;
	virtual void OnBindBatchCancel(unsigned int batchId, const SConnectionId& connectionId) override;
	virtual void RecvUnbindBatch(unsigned int batchId, const SConnectionId& connectionId, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& constEntitiesToUnbind) override;
	virtual void RecvChangeAuthorityBatch(std::shared_ptr<IReplicationView> pSourceView, bool shouldHaveAuthority, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicationRootsToChangeAuthority) override;
	virtual void RecvRemoteMethodCall(IReplicationView* pSourceView, SNetworkNodeId fromNodeId, SNetworkNodeId toNodeId, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, SRemoteMethodCall&& remoteCall) override;
	virtual CigResult<SRequestTokenSuccess, ERequestTokenFailure> RecvTokenRequest(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& requestParams) override;
	virtual void RecvTokenRelease(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t tokenId) override;
	virtual void RecvTokenEvent(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, const STokenEventParams& eventParams) override;
	virtual void OnTokensAbandoned(const IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void RecvEntitySnapshotUpdate(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, CSerializedStreamReader& reader, const bool isFlush) override;
	virtual ERecvLayoutChangeResult RecvEntityLayoutChange(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, const SNetEntitySignature& signature, CSerializedEntityLayout&& layout) override;
	virtual void RecvEntityLayoutConfirmed(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, unsigned int layoutHash) override;
	virtual bool RecvEntityLayoutFinal(IReplicationView* pSourceView, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, unsigned int newLayoutHash) override;
	virtual void RecvBuryRequest(EntityId entityId) override;
	virtual void RecvStowRequest(EntityId entityId, SStowRequest&& stowRequest) override;
	virtual IReplicationModel::EBindIndependentlyStreamableResult RecvBindIndependentlyStreamableEntityToPlayer(EntityId entityId, EntityId playerId) override;
	virtual void RecvUnbindIndependentlyStreamableEntityFromPlayer(EntityId entityId, EntityId playerId) override;
	virtual void RecvTeleportEntity(std::shared_ptr<IReplicationView> pSourceView, SEntityTeleportParams&& params) override;
	virtual void RecvTeleportCompleteNotification(SEntityTeleportResult&& result) override;
	virtual void RecvBubbleCreate(SActiveStreamingBubble&& bubble, std::weak_ptr<IReplicationView> pViewWeak) override;
	virtual void RecvBubbleUpdate(SActiveStreamingBubble&& bubble) override;
	virtual void RecvBubbleRemove(CryGUID&& bubbleId) override;
	virtual void RecvPlayerInstanceId(const EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId) override;
	virtual void OnNotifyCrossShardStow(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	virtual void RecvForeignStow(const eastl::span<EntityId>& entityIds) override;
	virtual void RecvEntityOwnershipUpdate(IReplicationView* pSourceView, EntityId entityId, const SReplicatedOwnership& ownership) override;
	virtual void RecvDebugForceRebindEntity(EntityId entityId, std::weak_ptr<IReplicationView> pOriginatingView) override;
	virtual void RecvDebugServerInfo(IReplicationView* pSourceView, const SDebugServerInfo& serverInfo) override;
	virtual void RecvDebugAuthorityChangeInfo(IReplicationView* pSourceView, CryStringT<char>&& authorityProcessName) override;
	virtual void RecvGameContextInfo(const char* levelName, const char* gameRules) override;
	virtual void RelayGameNetMsgToServer(IReplicationView* pSourceView, CSerializedStreamReader& reader) override;
	virtual void RelayGameNetMsgToClient(IReplicationView* pSourceView, const SNetworkNodeId& toNodeId, CSerializedStreamReader& reader) override;
	virtual void RelayGameNetMsgBroadcast(IReplicationView* pSourceView, CSerializedStreamReader& reader) override;
	virtual void RecvGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromPlayerId, CSerializedStreamReader& reader) override;
	virtual void RecvGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CSerializedStreamReader& reader) override;
	virtual void RecvGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CSerializedStreamReader& reader) override;
	virtual void RecvReleasePlayerFromShard(EntityId playerId, SDisconnectionInfo&& disconnection, const eastl::span<SStowRequest>& stowRequests) override;
	virtual void RecvLoadBalancingScore(std::shared_ptr<IReplicationView> pSourceView, float loadBalancingScore) override;
	virtual std::weak_ptr<IReplicationView> SendLocationResolutionRequest(const SSpawnResolutionRequest& requestData) override;
	virtual void AssignAuthorityPostBind(std::shared_ptr<IReplicationView> pSourceView, CigPODWeakPtr<const CReplicatedEntity> pReplicationRoot) override;
	virtual void Create(eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& entities, const SInventoryId& inventoryId) override;
	virtual void QueueTimer(const CTimeValue delay, CigFixedSizeFunction<192, 0, void(CTimeValue)>&& callback) override;
	virtual void SendBlockGameSimulationPause(CigPODWeakPtr<const CReplicatedEntity> pPlayerRepEnt) override;
	virtual void RecvBlockGameSimulation(bool shouldBlock) override;
	virtual void NetDumpSerializedVariableStats(const eastl::span<EntityId>& entityIds) const override;
	virtual void OnClientReadyToRequestESSBindings(EntityId playerEntity) override;
	virtual EMeshReadyState IsMeshReadyForPlayer(EntityId playerEntityId) const override;
	virtual CigOptionalErrorResult<SDisconnectionInfo> OnViewConnected(std::shared_ptr<IReplicationView> pSourceView) override;
	virtual void OnViewFirstBind(std::shared_ptr<IReplicationView> pSourceView) override;
	virtual void OnViewLastUnbind(std::shared_ptr<IReplicationView> pSourceView) override;

	void OnStartNetworkFrame_Sync();
	void OnEndNetworkFrame(std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingMainThreadOut, std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingNetworkThreadOut);
	void SendDebugAuthorityChangeInfo(std::shared_ptr<IReplicationView> pNewAuthority, std::shared_ptr<IReplicationView> pOldAuthority);
	void SendDebugServerInfo(const SDebugServerInfo& debugServerInfo);
	void Editor_CloneAllBinds(std::vector<SNetworkBindParams>& outParams) const;
	void OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void BindChangeLayout(EReplicatedEntityHandle handle, CEntityComponentNetworkPtrWrapper pComp, CSerializedEntityLayout&& layout);
	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CacheSolarSystemStreamingGroupRoots(const bool excludeServerOnly);
	void BeginDGSAssignmentPhase();
	void EndDGSAssignmentPhase();
	void DebugForceEntityAuthority(EntityId entityId, unsigned int connectionIdx);
	void NetDumpCurrentTerritoriesConfigurationToFile() const;
	void NetDumpCurrentTerritory(EntityId territoryId) const;
	void NetDumpEntityIdDistribution(size_t count) const;
	void NetDumpPlayers() const;
	void NetDumpProcessViewCommands(const eastl::span<unsigned int>& connectionIndices, CigFixedSizeFunction<32, 0, void(std::shared_ptr<IReplicationView>)>&& command) const;
	void NetDumpReplicatedEntities(unsigned int flags, const eastl::span<EntityId>& entityIds) const;
	void NetDumpReplicatedEntitiesToFile() const;
	void NetDumpTerritories() const;
	void NetworkTickPreUpdate();
	void NetworkTickPostUpdate();
	void AddEntityToDirtyList(EReplicatedEntityHandle handle);
	void TokenRequest(EReplicatedEntityHandle handle, const STokenRequestParams& requestParams);
	void TokenRelease(EReplicatedEntityHandle handle, uint16_t tokenId);
	void SendRemoteMethodCall(EReplicatedEntityHandle handle, SRemoteMethodCall&& remoteCall);
	void SendRemoteMethodCallResponse(EReplicatedEntityHandle handle, SNetworkNodeId toNodeId, SRemoteMethodCall&& remoteCall);
	void SendGameNetMsg(const CSerializedBuffer& buffer, SNetworkNodeId toNodeId, EGameNetMsgSendMode sendMode);
	void SendUpdateBubbleRemove(const SCachedStreamingBubble& bubble, const CCigBitSet<1024> unbindingViews);
	void SendUpdateBubbleCreate(const SCachedStreamingBubble& bubble, const CCigBitSet<1024>& bindingViews);
	void SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble, const CCigBitSet<1024>& views);
	void SendStreamingBubbleUpdate(const SActiveStreamingBubble& bubble, const CCigBitSet<1024>& views);
	void SendStreamingBubbleRemove(const CryGUID& bubbleId, const CCigBitSet<1024>& views);
	void SendLoadBalancingCost(float loadBalancingCost);
	void StartDummyServers(size_t count);
	void ProcessStarHashResult(CigPODWeakPtr<CReplicatedEntity> pRepEnt, bool isStreamedIn, const CCigBitSet<1024>& boundViewsBitSet);
	bool HasConnectionIdReadyForStreaming(const SConnectionId& connectionId) const;
	eastl::fixed_vector<std::weak_ptr<IReplicationView>, 2, true, eastl::allocator> GetInterestedServerViewsForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity);
	CCigBitSet<1024> GetInterestedServerConnectionsForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity, EContextViewState minState);
	void SetupTerritories();
	ISelectiveOCStreamingManager* GetISelectiveOCStreamingManager();
	void SetForceStreamIn(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, bool forceStreamIn);
	void UpdateForceStreamedInEntityHierarchy(CigPODWeakPtr<CReplicatedEntity> pRepEnt, bool forceStreamIn);
	void SetForceStreamOut(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, bool forceStreamOut);
	void ReleasePlayerFromShard(EntityId playerId, SDisconnectionInfo&& disconnection, std::vector<SStowRequest>&& stowRequests);
	void AsyncDisconnectPlayer(EntityId playerId, SDisconnectionInfo&& disconnection);
	void Bury(EntityId playerId, CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void Stow(CigPODWeakPtr<CReplicatedEntity> pRepEnt, SStowRequest&& stowRequest, EntityId playerId);
	void SetPlayerInstanceId(EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId);
	void TeleportEntity(std::shared_ptr<IReplicationView> pSourceView, SEntityTeleportParams&& params);
	void ChangeState(EContextViewState newState);
	bool IsStateSynced(EContextViewState state) const;
	unsigned int CountGameServerViews() const;
	void DebugForceRebindEntity(EntityId entityId, std::weak_ptr<IReplicationView> pOriginatingView);
	void BindIndependentlyStreamableEntityToPlayer(CigPODWeakPtr<CReplicatedEntity> pRepEnt, EntityId playerId);
	void UnbindIndependentlyStreamableEntityFromPlayer(CigPODWeakPtr<CReplicatedEntity> pRepEnt, EntityId playerId);

private:
	CigPODWeakPtr<const CReplicatedEntity> GetReplicatedEntity(EntityId entityId) const;
	void UnbindUnsubscribedConnectionsFromHierarchy();
	void OnStowPolicyChanged(CigPODWeakPtr<CReplicatedEntity> pRepEnt, const SAutoStowPolicy& policy);
	const SSubscription* GetSubscriptionByConnectionId(const SConnectionId& connectionId) const;
	const SSubscription* GetSubscriptionByPlayerEntityId(EntityId playerId) const;
	const SSubscription* GetSubscriptionByNetworkNodeId(SNetworkNodeId nodeId) const;

	template <typename Functor>
	void ApplyToViews(const CCigBitSet<1024>& viewBitSet, unsigned int eventFilter, Functor&& functor) const;

	template <typename Functor>
	void ApplyToViewsSkipInvalid(const CCigBitSet<1024>& viewBitSet, unsigned int eventFilter, Functor&& functor) const;

	template <typename Functor>
	void ApplyToAllViewsExcept(const CCigBitSet<1024>& viewBitSet, unsigned int eventFilter, const SConnectionId& exceptConnectionId, Functor&& functor) const;

	template <typename Functor>
	void ApplyToBoundViewsExcept(const CCigBitSet<1024>& viewBitSet, unsigned int eventFilter, const SConnectionId& exceptConnectionId, Functor&& functor) const;

	void AddAutoStowPolicyTimers(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entities);
	void EvictToZoneHost(CigPODWeakPtr<CReplicatedEntity> pRepEnt, CigPODWeakPtr<CReplicatedEntity> pZoneHostRepEnt);
	CigPODWeakPtr<CReplicatedEntity> FindEvictionRoot(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void StreamingBindToViews_Impl(const std::vector<eastl::span<CigPODWeakPtr<CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<CReplicatedEntity>>>>& bindGroups, const CCigBitSet<1024>& fullBindSet);
	void StreamingUnbindFromViews_Impl(const std::vector<eastl::span<CigPODWeakPtr<CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<CReplicatedEntity>>>>& bindGroup, const CCigBitSet<1024>& unbindBitSet);
	static void ConvertSubHierarchyToBindGroup(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, std::vector<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>, TempAllocator<std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>>>& outBindGroups, const CigFixedSizeFunction<32, 0, bool(CigPODWeakPtr<CReplicatedEntity>, CigPODWeakPtr<CReplicatedEntity>)>& predicate);
	void StreamingBindToViews(CigPODWeakPtr<CReplicatedEntity> pBindRepEnt, const CCigBitSet<1024>& fullBindSet);
	void StreamingUnbindFromViews(CigPODWeakPtr<CReplicatedEntity> pUnbindRepEnt, const CCigBitSet<1024>& unbindBitSet);
	uint16_t ReadEntitySnapshotUpdate(IReplicationView* pSourceView, CigPODWeakPtr<CReplicatedEntity> pRepEnt, CSerializedStreamReader& reader);
	void PublishConsoleStatusBuffers(std::vector<SStatusBufferEntry>& statusBuffers) const;
	void DestroyReplicatedEntities(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entities);
	void DestroyReplicatedEntityHierarchyNoEviction(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt);
	SStowBuryDestroyListContext DestroyReplicatedEntityHierarchy(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, const bool isStow);
	SStowBuryDestroyListContext GetReplicatedEntityHierarchySplitLists(const CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, const bool isStow, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& stowEntities, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& buryEntities);
	void QueueEntityEviction(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void ProcessPotentialEvictions();
	void PrepareStowBury();
	void QueueEntityDestroy(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void ProcessDestroyEntities();
	void UnregisterReplicatedEntities(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entitiesToUnregister);
	void QueuePotentialAuthorityChanges(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void ProcessPotentialAuthorityChanges();
	void ParentChangedUpdateAuthority(CigPODWeakPtr<CReplicatedEntity> pRepEnt, CigPODWeakPtr<CReplicatedEntity> pNewParent);
	void ChangeReplicatedEntityAuthority(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt, std::shared_ptr<IReplicationView> pNewAuthority, EAuthorityChangeBehavior behavior);
	void SetEntityAuthoritativeHost(CigPODWeakPtr<CReplicatedEntity> pRepEnt, std::weak_ptr<IReplicationView> pAuthorityView);
	void QueueViewTickEstablisher(std::weak_ptr<IReplicationView> pListenerWeak);
	void QueueModelTickEstablisher();
	std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> FindSolarSystemRoots();
	std::vector<CigPODWeakPtr<const CReplicatedEntity>, TempAllocator<CigPODWeakPtr<const CReplicatedEntity>>> NetDumpGetReplicatedEntities(const eastl::span<EntityId>& entityIds) const;
	CigResult<SRequestTokenSuccess, ERequestTokenFailure> ProcessTokenRequest(IReplicationView* pSourceView, CigPODWeakPtr<CReplicatedEntity> pRepEnt, const STokenRequestParams& requestParams);
	void ProcessTokenRelease(SNetworkNodeId releasingNodeId, CigPODWeakPtr<CReplicatedEntity> pRepEnt, uint16_t tokenId);
	void ReleaseAbandonedTokens(SNetworkNodeId abandonedNodeId, CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt);
	void RouteRemoteMethodCall(IReplicationView* pSourceView, SNetworkNodeId fromNodeId, SNetworkNodeId toNodeId, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, SRemoteMethodCall&& remoteCall);
	void TrackAuthorityChangeForPlayers(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, std::shared_ptr<IReplicationView> pOldAuthority, std::shared_ptr<IReplicationView> pNewAuthority);
	void DoBindIndependentlyStreamableEntityToPlayer(CigPODWeakPtr<CReplicatedEntity> pRepEnt, EntityId playerId);
	void DoTeleportEntity(std::shared_ptr<IReplicationView> pSourceView, SEntityTeleportParams&& params);
	void SendBlockGameSimulationResume(CigPODWeakPtr<CReplicatedEntity> pPlayerRepEnt);
	void DoUnbindIndependentlyStreamableEntityFromPlayer(CigPODWeakPtr<CReplicatedEntity> pRepEnt, EntityId playerId);
	bool ReportMalformedOCs(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	bool ValidateAndFixEntityFlags(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	bool ValidateAndFixParentAttachments(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void RejectEntity(CigPODWeakPtr<CReplicatedEntity> pRootRepEnt, SInventoryId inventoryId);
	bool AdjustStreamingRadius(CigPODWeakPtr<CReplicatedEntity> pRepEnt, double radius, Vec3_tpl<double> pos);
	void RegisterEntityHierarchy(CigPODWeakPtr<CReplicatedEntity> pRepEnt, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& invalidEntitiesInOut);
	void RehookOrphanEntities(const eastl::span<CigPODWeakPtr<CReplicatedEntity>>& entitiesToCreate, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& invalidEntitiesInOut);
	size_t ProcessEntitiesWithExternalRoots(const SInventoryId& inventoryId, size_t maxExternalRoots, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& entitiesToCreateInOut, std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>& invalidEntitiesInOut);
	void DoBury(EntityId playerId, CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void DoStow(CigPODWeakPtr<CReplicatedEntity> pRepEnt, SStowRequest&& stowRequest, EntityId playerId);
	void DoMultiStow(const eastl::span<SStowRequest>& requests);
	bool ValidateStowRequest(CigPODWeakPtr<CReplicatedEntity> pRepEnt) const;
	bool ValidateBuryRequest(CigPODWeakPtr<CReplicatedEntity> pRepEnt) const;
	JobManager::EBatchID ReadReplicatedEntityChangesFromGame();
	void UpdateReplicatedEntityPropertiesBitsProfiling(CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity, uint16_t dirtyFlags);
	void PostReplicatedEntityPropertiesBitsProfiling();
	void QueuePotentialViewBindChange(CigPODWeakPtr<CReplicatedEntity> pRepEnt);
	void ProcessPotentialViewBindChanges();
	void QueueViewBindChange(CigPODWeakPtr<CReplicatedEntity> pRepEnt, const CCigBitSet<1024>& desiredViewBinds);
	void ProcessQueuedViewBindChanges();
	void QueueToNetworkDirtyEntity(CigPODWeakPtr<CReplicatedEntity> pRepEnt, uint16_t dirtyFlags);
	void ProcessToNetworkDirtyEntities();
	void WriteReplicatedEntityChangesToGame();
	CryStringT<char> GetConnectionsAsString(const CCigBitSet<1024>& connections) const;
	CCigBitSet<1024> ForceAlwaysStreamedInEntities(CigPODWeakPtr<CReplicatedEntity> pRepEnt, const CCigBitSet<1024>& targetViews);
	void ProcessForceStreamedInEntities();
	bool IsFullyStreamedOut(CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt) const;
	void DoAsyncDisconnectPlayer(EntityId playerId, SDisconnectionInfo&& disconnection);
	void WriteStreamingGroupRootSummary(const char* sFormat, ...) const;

private:
	const SReplicationModelConfig* m_config;
	bool m_isDead;
	bool m_shouldFlushFunctorQueue;
	bool m_needsCompleteEndNetworkFrame;
	std::vector<CCigDynamicBitSet<64>> m_workerDirtyVariables;
	CFunctorQueue m_establisherQueue;
	CFunctorQueue m_createQueue;
	CFunctorQueue m_functorQueue;
	CFunctorQueue m_stowBuryQueue;
	CIGRWLock m_fromGameDirtyEntitiesRWLock;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_fromGameDirtyEntities;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_fromGameDirtyEntitiesBackBuffer;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_toGameDirtyEntities;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_toGameDirtyEntitiesBackBuffer;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_toNetworkDirtyEntities;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_potentialAuthorityChanges;
	std::vector<SReplicatedEntityPropertiesBitsProfiling> m_replicatedEntityPropertiesBitsProfiling;
	CTimeValue m_replicatedEntityPropertiesBitsProfilingNextAnalyticsPost;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_potentialViewBindChanges;
	CIGThreadSafeObjectContainer<SQueuedViewBindChange> m_viewBindChangesFront;
	CIGThreadSafeObjectContainer<SQueuedViewBindChange> m_viewBindChangesBack;
	CNetTimer m_timer;
	std::shared_ptr<CReplicationViewEntityGraph> m_pEntityGraphView;
	std::shared_ptr<CReplicationViewEditor> m_pEditorView;
	std::unique_ptr<CGameContextProxy> m_pGameContextProxy;
	std::unique_ptr<CTerritoryManagerLegacy> m_pTerritoryManagerLegacy;
	std::unique_ptr<CDGSManager> m_pDGSManager;
	std::unique_ptr<CTerritoryManager> m_pTerritoryManager;
	std::unique_ptr<CDGSAssignmentManager> m_pDGSAssignmentManager;
	std::unique_ptr<CSpawnResolutionNetworkBridge> m_pSpawnResolutionBridge;
	std::unique_ptr<CSpawnResolutionClient> m_pSpawnResolutionClient;
	const unsigned int m_contextFlags;
	CIGCriticalSection m_unsubscribeCS;
	CCigBitSet<1024> m_subscriptionsBitSet;
	CCigBitSet<1024> m_subscriptionsForServersBitSet;
	CCigBitSet<1024> m_subscriptionsForAllBatchesBitSet;
	CCigBitSet<1024> m_subscriptionsForIndependentlyStreamables;
	CCigBitSet<1024> m_subscriptionsForUnstreamables;
	std::array<SSubscription, 1024> m_subscriptionsArray;
	std::array<unsigned int, 1024> m_authorityMappingArray;
	std::unordered_map<EntityId, unsigned int> m_subscriptionsPlayerMap;
	std::unordered_map<SNetworkNodeId, unsigned int> m_subscriptionsNetworkNodeMap;
	cig::phmap_adapter::flat_hash_map<SNetworkNodeId, CCigBitSet<1024>, cig::hash<SNetworkNodeId>, cig::equal_to<SNetworkNodeId>, eastl::allocator> m_authorityToPlayerIndexMap;
	CIGCriticalSection_NonRecursive m_connectionsToUnbindFromHierarchyCS;
	CCigBitSet<1024> m_connectionsToUnbindFromHierarchy;
	std::vector<SConnectionId> m_unbindingConnectionIds;
	std::vector<std::shared_ptr<IReplicationView>> m_removedSubscriptionListeners;
	CEntityPtrsByEntityId<CigPODWeakPtr<const CReplicatedEntity>, 16> m_replicatedEntityPtrsByEntityId;
	CReplicatedEntityLookupIdManager m_replicatedEntityLookupIdManager;
	cig::phmap_adapter::flat_hash_set<CigPODWeakPtr<CReplicatedEntity>, SReplicatedEntityWeakPtrHash, cig::equal_to<CigPODWeakPtr<CReplicatedEntity>>, eastl::allocator> m_independentlyStreamables;
	CigPODWeakPtr<CReplicatedEntity> m_pRootReplicatedEntity;
	cig::phmap_adapter::flat_hash_map<EntityId, eastl::vector<SOrphanRejectionInfo, eastl::allocator>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_orphanedEntitiesByMissingParentId;
	std::unique_ptr<CContextEstablisher> m_pEstablisher;
	EContextViewState m_currentState;
	unsigned int m_deferredFinalizeBatchCount;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_replicatedEntityEvictionList;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>> m_replicatedEntityDestroyList;
	SDebugServerInfo m_remoteServerDebugInfo;
	CryStringT<char> m_remoteAuthorityName;
	CTimeValue m_lastDebugInfoSendTime;
	unsigned int m_frameCounter;
	CStarHashService* m_pStarHashService;
	CSelectiveOCStreamingManager* m_pSelectiveOCStreamingManager;
	std::unique_ptr<CStreamingBubbleManager> m_pStreamingBubbleManager;
	std::vector<unsigned int> m_alwaysStreamedInEntityClasses;
	unsigned int m_statusPublisherHandle;
	SStreamingGroupRootCache m_unstreamableStreamingGroupRootCache;
	std::unique_ptr<CLoadCostCalculator> m_pLoadCostCalculator;
	std::array<unsigned int, 4> m_remoteHostTypeCounter;
	std::vector<SAbandonedTokens> m_abandonedTokensQueue;
	bool m_isProcessingUnbinds;
	std::unique_ptr<CEntitySubscriptionServiceClient> m_entitySubscriptionServiceClient;
	std::unique_ptr<CMissionServiceClient> m_missionServiceClient;
	eastl::vector<std::shared_ptr<CReplicationViewNetworkedDummy>, eastl::allocator> m_dummyServerViews;
};
