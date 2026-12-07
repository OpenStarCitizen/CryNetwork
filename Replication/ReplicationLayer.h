#pragma once

#include <EASTL/span.h>
#include <CryCore/Memory/TempAllocator.h>
#include <CryNetwork/INetwork.h>
#include <memory>
#include <vector>

#include "Replication/ReplicationDefs.h"

class CEntityComponentNetworkPtrWrapper;
class CReplicationModel;
class CSerializedBuffer;
class CSerializedEntityLayout;
class IReplicationModel;
struct CryGUID;
struct IGameContext;
struct ISelectiveOCStreamingManager;
struct ISaveGameSerializerHelper;
struct SActiveStreamingBubble;
struct SAutoStowPolicy;
struct SDisconnectionInfo;
struct SEntityTeleportParams;
struct SNetworkBindParams;
struct SNetworkNodeId;
struct SNetworkProfilingStats;
struct SRemoteMethodCall;
struct SStowRequest;
struct STokenRequestParams;

namespace JobManager
{
	enum class EBatchID;
}

class CReplicationLayer final : public INetReplicationLayer
{
public:
	CReplicationLayer(IGameContext* pGameContext, unsigned int flags);
	virtual ~CReplicationLayer() override;

	virtual bool IsLoadingOrStartingUp() const override;
	virtual void AsyncDisconnectPlayer(EntityId playerId, SDisconnectionInfo&& disconnection) override;
	virtual void ReleasePlayerFromShard(EntityId playerId, SDisconnectionInfo&& disconnection, std::vector<SStowRequest>&& stowRequests) override;
	virtual void BindChangeLayout(EReplicatedEntityHandle handle, CEntityComponentNetworkPtrWrapper pNetworkComponentWrapper, CSerializedEntityLayout&& layout) override;
	virtual void TokenRequest(EReplicatedEntityHandle handle, const STokenRequestParams& requestParams) override;
	virtual void TokenRelease(EReplicatedEntityHandle handle, uint16_t tokenId) override;
	virtual void SendRemoteMethodCall(EReplicatedEntityHandle handle, SRemoteMethodCall&& remoteCall) override;
	virtual void SendRemoteMethodCallResponse(EReplicatedEntityHandle handle, SNetworkNodeId toNodeId, SRemoteMethodCall&& remoteCall) override;
	virtual void SendGameNetMsg(CSerializedBuffer&& buffer, const SNetworkNodeId& toNodeId, EGameNetMsgSendMode sendMode) override;
	virtual void AddEntityToDirtyList(EReplicatedEntityHandle handle) override;
	virtual void BindIndependentlyStreamableEntityToPlayer(EReplicatedEntityHandle handle, EntityId playerId) override;
	virtual void UnbindIndependentlyStreamableEntityFromPlayer(EReplicatedEntityHandle handle, EntityId playerId) override;
	virtual void Create(const eastl::span<SNetworkBindParams>& bindParams) override;
	virtual void Bury(EntityId entityId) override;
	virtual void Stow(EntityId entityId, SStowRequest&& stowRequest) override;
	virtual void SetPlayerInstanceId(EReplicatedEntityHandle handle, EPlayerInstanceSlot slot, EntityId instanceId) override;
	virtual void SetAutoStowPolicy(EntityId entityId, SAutoStowPolicy&& stowPolicy) override;
	virtual void SetAutoStowPolicy(EReplicatedEntityHandle handle, SAutoStowPolicy&& stowPolicy) override;
	virtual ISelectiveOCStreamingManager* GetISelectiveOCStreamingManager() override;
	virtual void SaveReplicationModel(ISaveGameSerializerHelper& serializer) const override;
	virtual void LoadReplicationModel(ISaveGameSerializerHelper& serializer) override;
	virtual void TeleportEntity(SEntityTeleportParams&& params) override;
	virtual void CreateStreamingBubble(SActiveStreamingBubble&& bubble) override;
	virtual void DestroyStreamingBubble(CryGUID&& uuid) override;
	virtual unsigned int WriteStreamingGroupRootSummary(char* pBuffer, unsigned int bufferSize) override;

	IReplicationModel* GetIReplicationModel();
	CReplicationModel* GetReplicationModel();

	void OnStartNetworkFrame_Sync();
	void OnStartNetworkFrame_Async();
	void OnEndNetworkFrame(
		std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingMainThreadOut,
		std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingNetworkThreadOut);
	void DebugForceRebindEntity(EntityId entityId);
	void GetProfilingStatistics(SNetworkProfilingStats& stats);
	void NetworkTickPreUpdate();
	void NetworkTickPostUpdate();
	void Editor_CloneAllBinds(std::vector<SNetworkBindParams>& outParams) const;

private:
	std::unique_ptr<CReplicationModel> m_pReplicationModel;
};
