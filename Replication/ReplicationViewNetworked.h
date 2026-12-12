#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include <EASTL/span.h>
#include <EASTL/vector_map.h>

#include "CryCore/CryGUID.h"
#include "CryCore/Functional/CigFunction.h"
#include "CryCore/Memory/TempAllocator.h"
#include "CryEntitySystem/IEntity.h"
#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "CrySystem/TimeValue.h"
#include "CryThreading/CigThreadSafeContainer.h"
#include "Memory/CigPODWeakPtr.h"
#include "Replication/NetMsgRouter.h"
#include "Replication/RMQ/CommonDefs.h"
#include "Replication/ReplicationMessageQueue.h"
#include "Replication/ReplicationViewAsyncSpawns.h"
#include "Replication/SerializedMsgTypes.h"
#include "Replication/SerializedNetMsgs.h"

class CBitStream;
class CDGSManager;
class CLoadCostCalculator;
class CNetChannel;
class CPacket;
class CReplicatedEntity;
class CReplicatedEntityView;
class CReplicationModel;
class CSerializedStreamReader;
class CSerializedStreamWriter;
struct SActiveStreamingBubble;
struct SBindBatchData;
struct SDisconnectionInfo;
struct SEntityTeleportParams;
struct SEntityTeleportResult;
struct SNetworkNodeId;
struct SParentAndTransform;
struct SRemoteMethodCall;
struct SReplicationViewNetworkedConfig;
struct SSpawnResolutionRequest;
struct SSpawnResolutionResult;
struct SStowRequest;
struct STokenEventParams;
struct STokenRequestParams;
enum class EContextViewState : uint8_t;
enum class EHostType;
enum class EPlayerInstanceSlot;

class CReplicationViewNetworked : public CReplicationViewAsyncSpawns
{
public:
	class CCET_WaitRemoteState : public IContextEstablishTask
	{
	public:
		explicit CCET_WaitRemoteState(CReplicationViewNetworked* pView)
			: m_pView(pView)
		{
		}

		CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int stateIndex, const CTimeValue& runningTime) override;
		const char* GetName() const override;
		EProfiledSubsystem GetSubsystem() const override;

	private:
		CReplicationViewNetworked* m_pView = nullptr;
	};

	static std::shared_ptr<CReplicationViewNetworked> CreateReplicationViewNetworked(CNetChannel* pChannel, EHostType remoteHostType);

	~CReplicationViewNetworked() override;

	CigOptionalErrorResult<SDisconnectionInfo> OnPacket(CTimeValue asyncRecvTime, std::unique_ptr<CPacket> pPacket);
	void OnWritable();
	void ScheduleSendData();
	void OnChannelDestroyed(EDisconnectionCause disconnectionCause);
	void MarkEntityDirty(CigPODWeakPtr<CReplicatedEntityView> pRepEntView);
	CNetChannel* GetChannel() const { return m_pChannel; }
	void SendProcessInfo(const eastl::string_view& processName);
	void SendGameContextInfo(const char* szMapName, const char* szGameRules);

	unsigned int GetReplicationViewEvents(EContextViewState state) const override;
	SNetworkNodeId GetRemoteNetworkNodeId() const override;
	EHostType GetRemoteHostType() const override;
	const char* GetUnitClaimLabel() const override;
	EntityId GetClientPlayerEntityId() const override;
	const SDebugServerInfo& GetDebugServerInfo() const override;
	const char* GetProcessName() const override;
	CigResult<EContextEstablisherTickResult, SDisconnectionInfo> TickEstablisher() override;
	bool IsReadyForAuthority(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const override;
	void OnModelChangedState(EContextViewState state) override;
	void ScheduleWriteMessages() override;
	void SendGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromEntityId, CBitStream& stream) override;
	void SendGameNetMsgToClient(const SNetworkNodeId& nodeId, CBitStream& stream) override;
	void SendGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CBitStream& stream) override;
	void SendForceRebindEntity(EntityId entityId) override;
	void SendDebugServerInfo(const SDebugServerInfo& serverInfo) override;
	void SendDebugAuthorityChangeInfo(const eastl::basic_string_view<char>& authorityProcessName) override;
	void SendReleasePlayerFromShard(EntityId playerId, const SDisconnectionInfo& disconnection, const std::vector<SStowRequest>& stowRequests) override;
	bool Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup) override;
	bool BindBatchAsyncSpawnsCompleted(unsigned int batchId) override;
	bool Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup) override;
	bool BindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEntToBind) override;
	bool UnbindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEntToUnbind) override;
	void Stow(CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest) override;
	void Bury(CigPODWeakPtr<const CReplicatedEntity> pRootReplicatedEntity, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities) override;
	void SendStowRequest(EntityId entityId, SStowRequest&& stowRequest) override;
	void SendBuryRequest(EntityId entityId) override;
	void SendBindIndependentlyStreamableEntityToPlayer(const EntityId entityId, const EntityId playerId) override;
	void SendUnbindIndependentlyStreamableEntityFromPlayer(const EntityId entityId, const EntityId playerId) override;
	void SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& remoteCall) override;
	void SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& remoteCall, SNetworkNodeId fromNodeId) override;
	void SendRemoteMethodCallResponse(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& remoteCall, SNetworkNodeId toNodeId) override;
	void SendTokenRequest(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& requestParams) override;
	void SendTokenRelease(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, unsigned short tokenId) override;
	void SendTokenEvent(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenEventParams& eventParams) override;
	void SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	void SendEntityLayoutConfirmed(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	void SendEntityLayoutFinal(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	void SendEntityLayoutMismatch(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	void SendEntityLayoutCompareAndDisconnect(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) override;
	void SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities, bool bHasAuthority) override;
	void RequestViewSyncForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, unsigned short dirtyPropertiesFlags) override;
	void SendTeleportEntity(const SEntityTeleportParams& params) override;
	void SendTeleportCompleteNotification(SEntityTeleportResult&& result) override;
	bool IsLocalStateAtOrBeyond(EContextViewState state) const override;
	void SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble) override;
	void SendStreamingBubbleUpdate(const SActiveStreamingBubble& bubble) override;
	void SendStreamingBubbleRemove(const CryGUID& bubbleId) override;
	void SendUpdateBubbleCreate(const SActiveStreamingBubble& bubble) override;
	void SendUpdateBubbleRemove(const CryGUID& bubbleId) override;
	void SendLocationResolutionRequest(const SSpawnResolutionRequest& requestData) override;
	void SendLocationResolutionCancellation(const CryGUID& requestId) override;
	void SendLocationResolutionResult(const CryGUID& requestId, SSpawnResolutionResult&& result) override;
	void SendBlockGameSimulationPause() override;
	void SendBlockGameSimulationResume() override;
	void NotifyModelOfStateChange(EContextViewState nextState) override;
	virtual void OnClientReadyToRequestESSBindings();

private:
	friend class CCET_SendGameHashesForCheck;
	friend class CCET_SendProcessInfo;
	friend class CCET_ShareGameContextInfo;
	friend class CCET_ShareShardInfo;
	friend class CCET_SendExistingPlayerAuthority;
	friend class CCET_RequestESSBindings;
	friend class CCET_ResolvePlayerLocation;
	friend class CCET_ServerReadyForStreaming;
	friend class CCET_SendSetDebugTerritoryName;

	friend class CLoadCostCalculator;

	CReplicationViewNetworked(CNetChannel* pChannel, CReplicationModel* pReplicationModel, EHostType remoteHostType, bool bindAllEntities);
	void TickLoadCost();

	void SendPlayerInstanceId(const EntityId playerId, EPlayerInstanceSlot slot, EntityId instanceId) override;
	void ClearAllState() override;
	void DisconnectImpl(SDisconnectionInfo&& disconnection) override;
	CigOptionalErrorResult<SDisconnectionInfo> SendPostSpawnSnapshots(const std::shared_ptr<SBindBatchData>& pBatchData) override;

	EHostType GetLocalHostType() const;
	size_t GetResetDirtyListSize() const;
	cig::rmq::ESendResult SendMsg(
		unsigned int msgTypeId,
		bool isReliable,
		size_t estimatedMinMsgBytes,
		const CigTemporaryFunction<void(CSerializedStreamWriter&)>& writeFn,
		CigFixedSizeFunction<24, 0, void(bool)>&& deliveryCallback = {});
	cig::rmq::ESendResult QueueNetMsg(
		CNetMsg&& msg,
		CigFixedSizeFunction<24, 0, void(bool)>&& deliveryCallback = {});
	void ScheduleSendAcks();
	void ScheduleProcessReceivedPackets();
	void ScheduleMessageCompletionCallbacks();
	void SendStateChangeToRemoteHost(EContextViewState state);
	void CheckForDirtyIndependentBindOverrides();
	CigOptionalErrorResult<SDisconnectionInfo> WriteMessages();
	void GetEstablishmentOrder();
	bool UnbindInternal(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup);
	bool CreateOverriddenParentAndTransformForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, SParentAndTransform& parentAndTransformOut) const;
	void SendTestMessages();
	void SendShardInfo();
	CigOptionalErrorResult<SDisconnectionInfo> SendPostSpawnSnapshotFlush(CigPODWeakPtr<CReplicatedEntityView> pRepEntView);
	void SendEntitySnapshotFlush(CigPODWeakPtr<CReplicatedEntityView> pRepEntView);
	void DoEntitySnapshotFlush(CigPODWeakPtr<CReplicatedEntityView> pRepEntView);
	void SendBindBatchBegin(unsigned int batchId);
	void SendBindBatchAddBind(unsigned int batchId, CigPODWeakPtr<CReplicatedEntityView> pRepEntView, const SParentAndTransform& parentAndTransform);
	void SendBindBatchWaitingForAsyncSpawns(unsigned int batchId);

	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgTestMessage(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgForceRebindEntity(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgDebugServerInfo(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgDebugAuthorityChangeInfo(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgProcessInfo(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgShardInfo(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgViewChangeState(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgStowRequest(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBuryRequest(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBindIndependentlyStreamableEntityToPlayer(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgUnbindIndependentlyStreamableEntityFromPlayer(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntityLayoutChange(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntityLayoutConfirmed(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntityLayoutFinal(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntityLayoutMismatch(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntityLayoutCompareAndDisconnect(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntitySnapshotUpdate(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgEntitySnapshotFlush(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgRemoteMethodCall(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgRemoteMethodCallResponse(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgRemoteMethodCallFrom(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgTokenRequest(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgTokenRelease(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgTokenEvent(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgTeleportEntity(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgTeleportEntityNotification(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBindBatchBegin(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBindBatchAddBind(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBindBatchWaitingForAsyncSpawns(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBindBatchAsyncSpawnsCompleted(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBindBatchEnd(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgUnbindBatch(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgAuthorityBatch(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgStreamingBubbleCreate(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgStreamingBubbleUpdate(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgStreamingBubbleRemove(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgUpdateBubbleCreate(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgUpdateBubbleRemove(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgPlayerInstanceId(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgGameContextInfo(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgGameDataHashes(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgGameNetMsgToServer(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgGameNetMsgToClient(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgGameNetMsgBroadcast(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgLocationResolutionRequest(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgLocationResolutionCancellation(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgLocationResolutionResult(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgBlockGameSimulation(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgSetDebugTerritoryName(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgReleasePlayerFromShard(unsigned int msgTypeId, CSerializedStreamReader& reader);
	CigOptionalErrorResult<SDisconnectionInfo> RecvMsgLoadBalancingCost(unsigned int msgTypeId, CSerializedStreamReader& reader);

	static CNetMsgRouter s_netMsgRouter;

	const SReplicationViewNetworkedConfig* m_config = nullptr;
	cig::rmq::SConnectionInfo m_connectionInfo;
	CryStringT<char> m_processName;
	CReplicationMessageQueue m_rmq;
	CNetChannel* m_pChannel = nullptr;
	const bool m_bLocal = false;
	const bool m_bindAllEntities = false;
	EContextViewState m_remoteState;
	CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntityView>> m_dirtyList;
	SDebugServerInfo m_serverInfo;
	struct
	{
		CTimeValue m_lastSendAsyncTime;
		double m_bytesAccumulator = 0.0;
	} m_testMsgSender;
	eastl::vector_map<CigPODWeakPtr<CReplicatedEntityView>, SParentAndTransform, cig::less<CigPODWeakPtr<CReplicatedEntityView>>> m_independentBindToPreviousHierarchyPosition;
	CTimeValue m_nextSendDataDeadline;
	CDGSManager* const m_pDGSManager;
	std::unique_ptr<CLoadCostCalculator> m_pLoadCostCalculator;
};
