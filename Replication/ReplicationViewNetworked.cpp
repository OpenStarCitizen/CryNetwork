#include "StdAfx.h"
#include "Replication/ReplicationViewNetworked.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

#include "Gateway/NetChannel.h"
#include "Gateway/Packet.h"
#include "Gateway/PacketHeader.h"
#include "NetCVars.h"
#include "Network.h"
#include "Replication/CET_ReplicationModel.h"
#include "Replication/CET_ReplicationView.h"
#include "Replication/CET_ReplicationViewNetworked.h"
#include "Replication/ContextEstablisher.h"
#include "Replication/GameContextProxy.h"
#include "Replication/HostType.h"
#include "Replication/IReplicationModel.h"
#include "Replication/LayoutCompare.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/ReplicatedEntityView.h"
#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationLayer.h"
#include "Replication/ReplicationModel.h"
#include "Replication/SerializedMsgTypes.h"
#include "Replication/SerializedNetMsgs.h"
#include "Replication/Services/SpawnResolutionClient.h"
#include "Replication/Services/SpawnResolutionNetworkBridge.h"
#include "Replication/StreamingBubbleManager.h"

namespace
{
	using EBindState = CReplicatedEntityView::EBindState;

	const char* GetBindStateName(CReplicatedEntityView::EBindState state)
	{
		switch (state)
		{
		case CReplicatedEntityView::EBindState::Binding:
			return "Binding";
		case CReplicatedEntityView::EBindState::Bound:
			return "Bound";
		default:
			return "Unknown";
		}
	}
}

struct SReplicationViewNetworkedConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SReplicationViewNetworkedConfig>;
	friend class ICigStartupConfig;

	explicit SReplicationViewNetworkedConfig(StartupConfig::IConfigManager* pManager)
		: StartupConfig::IConfig(pManager, "net_rl", "netview", "ReplicationViewNetworked settings")
		, dirty_list_max_server(this, "dirty_list_max_server", 3200000)
		, dirty_list_keep_server(this, "dirty_list_keep_server", 320000)
		, dirty_list_max_client(this, "dirty_list_max_client", 1600000)
		, dirty_list_keep_client(this, "dirty_list_keep_client", 160000)
		, snaphot_writes_max_to_server(this, "snaphot_writes_max_to_server", std::numeric_limits<int>::max())
		, snaphot_writes_max_to_client(this, "snaphot_writes_max_to_client", std::numeric_limits<int>::max())
		, snaphot_writes_max_server_to_replicant(this, "snaphot_writes_max_server_to_replicant", std::numeric_limits<int>::max())
		, snaphot_writes_max_client_to_replicant(this, "snaphot_writes_max_client_to_replicant", std::numeric_limits<int>::max())
	{
	}

public:
	StartupConfig::SValue<int> dirty_list_max_server;
	StartupConfig::SValue<int> dirty_list_keep_server;
	StartupConfig::SValue<int> dirty_list_max_client;
	StartupConfig::SValue<int> dirty_list_keep_client;
	StartupConfig::SValue<int> snaphot_writes_max_to_server;
	StartupConfig::SValue<int> snaphot_writes_max_to_client;
	StartupConfig::SValue<int> snaphot_writes_max_server_to_replicant;
	StartupConfig::SValue<int> snaphot_writes_max_client_to_replicant;
};

StartupConfig::SAutoRegisterConfig<SReplicationViewNetworkedConfig> g_AutoRegConfigSReplicationViewNetworkedConfig;

CNetMsgRouter CReplicationViewNetworked::s_netMsgRouter =
{
	{ ENetMsgType::TestMessage, &CReplicationViewNetworked::RecvMsgTestMessage },
	{ ENetMsgType::ForceRebindEntity, &CReplicationViewNetworked::RecvMsgForceRebindEntity },
	{ ENetMsgType::DebugServerInfo, &CReplicationViewNetworked::RecvMsgDebugServerInfo },
	{ ENetMsgType::DebugAuthorityChangeInfo, &CReplicationViewNetworked::RecvMsgDebugAuthorityChangeInfo },
	{ ENetMsgType::ProcessInfo, &CReplicationViewNetworked::RecvMsgProcessInfo },
	{ ENetMsgType::ShardId, &CReplicationViewNetworked::RecvMsgShardInfo },
	{ ENetMsgType::ViewChangeState, &CReplicationViewNetworked::RecvMsgViewChangeState },
	{ ENetMsgType::StowRequest, &CReplicationViewNetworked::RecvMsgStowRequest },
	{ ENetMsgType::BuryRequest, &CReplicationViewNetworked::RecvMsgBuryRequest },
	{ ENetMsgType::EntityBindIndependentlyStreamable, &CReplicationViewNetworked::RecvMsgBindIndependentlyStreamableEntityToPlayer },
	{ ENetMsgType::EntityUnbindIndependentlyStreamable, &CReplicationViewNetworked::RecvMsgUnbindIndependentlyStreamableEntityFromPlayer },
	{ ENetMsgType::EntityLayoutChange, &CReplicationViewNetworked::RecvMsgEntityLayoutChange },
	{ ENetMsgType::EntityLayoutConfirmed, &CReplicationViewNetworked::RecvMsgEntityLayoutConfirmed },
	{ ENetMsgType::EntityLayoutFinal, &CReplicationViewNetworked::RecvMsgEntityLayoutFinal },
	{ ENetMsgType::EntityLayoutMismatch, &CReplicationViewNetworked::RecvMsgEntityLayoutMismatch },
	{ ENetMsgType::EntityLayoutCompareAndDisconnect, &CReplicationViewNetworked::RecvMsgEntityLayoutCompareAndDisconnect },
	{ ENetMsgType::EntitySnapshotUpdate, &CReplicationViewNetworked::RecvMsgEntitySnapshotUpdate },
	{ ENetMsgType::EntitySnapshotFlush, &CReplicationViewNetworked::RecvMsgEntitySnapshotFlush },
	{ ENetMsgType::EntityRemoteMethod, &CReplicationViewNetworked::RecvMsgRemoteMethodCall },
	{ ENetMsgType::EntityRemoteMethodResponse, &CReplicationViewNetworked::RecvMsgRemoteMethodCallResponse },
	{ ENetMsgType::EntityRemoteMethodFrom, &CReplicationViewNetworked::RecvMsgRemoteMethodCallFrom },
	{ ENetMsgType::EntityTokenRequest, &CReplicationViewNetworked::RecvMsgTokenRequest },
	{ ENetMsgType::EntityTokenRelease, &CReplicationViewNetworked::RecvMsgTokenRelease },
	{ ENetMsgType::EntityTokenEvent, &CReplicationViewNetworked::RecvMsgTokenEvent },
	{ ENetMsgType::EntityTeleport, &CReplicationViewNetworked::RecvMsgTeleportEntity },
	{ ENetMsgType::EntityTeleportNotification, &CReplicationViewNetworked::RecvMsgTeleportEntityNotification },
	{ ENetMsgType::BindBatchBegin, &CReplicationViewNetworked::RecvMsgBindBatchBegin },
	{ ENetMsgType::BindBatchAddBind, &CReplicationViewNetworked::RecvMsgBindBatchAddBind },
	{ ENetMsgType::BindBatchWaitingForAsyncSpawns, &CReplicationViewNetworked::RecvMsgBindBatchWaitingForAsyncSpawns },
	{ ENetMsgType::BindBatchAsyncSpawnsCompleted, &CReplicationViewNetworked::RecvMsgBindBatchAsyncSpawnsCompleted },
	{ ENetMsgType::BindBatchEnd, &CReplicationViewNetworked::RecvMsgBindBatchEnd },
	{ ENetMsgType::UnbindBatch, &CReplicationViewNetworked::RecvMsgUnbindBatch },
	{ ENetMsgType::AuthorityBatch, &CReplicationViewNetworked::RecvMsgAuthorityBatch },
	{ ENetMsgType::StreamingBubbleCreate, &CReplicationViewNetworked::RecvMsgStreamingBubbleCreate },
	{ ENetMsgType::StreamingBubbleUpdate, &CReplicationViewNetworked::RecvMsgStreamingBubbleUpdate },
	{ ENetMsgType::StreamingBubbleRemove, &CReplicationViewNetworked::RecvMsgStreamingBubbleRemove },
	{ ENetMsgType::UpdateBubbleCreate, &CReplicationViewNetworked::RecvMsgUpdateBubbleCreate },
	{ ENetMsgType::UpdateBubbleRemove, &CReplicationViewNetworked::RecvMsgUpdateBubbleRemove },
	{ ENetMsgType::PlayerInstanceId, &CReplicationViewNetworked::RecvMsgPlayerInstanceId },
	{ ENetMsgType::GameContextInfo, &CReplicationViewNetworked::RecvMsgGameContextInfo },
	{ ENetMsgType::GameDataHashes, &CReplicationViewNetworked::RecvMsgGameDataHashes },
	{ ENetMsgType::GameMsgToServer, &CReplicationViewNetworked::RecvMsgGameNetMsgToServer },
	{ ENetMsgType::GameMsgToClient, &CReplicationViewNetworked::RecvMsgGameNetMsgToClient },
	{ ENetMsgType::GameMsgBroadcast, &CReplicationViewNetworked::RecvMsgGameNetMsgBroadcast },
	{ ENetMsgType::LocationResolutionRequest, &CReplicationViewNetworked::RecvMsgLocationResolutionRequest },
	{ ENetMsgType::LocationResolutionCancellation, &CReplicationViewNetworked::RecvMsgLocationResolutionCancellation },
	{ ENetMsgType::LocationResolutionResult, &CReplicationViewNetworked::RecvMsgLocationResolutionResult },
	{ ENetMsgType::BlockGameSimulation, &CReplicationViewNetworked::RecvMsgBlockGameSimulation },
	{ ENetMsgType::SetDebugTerritoryName, &CReplicationViewNetworked::RecvMsgSetDebugTerritoryName },
	{ ENetMsgType::ReleasePlayerFromShard, &CReplicationViewNetworked::RecvMsgReleasePlayerFromShard },
	{ ENetMsgType::LoadBalancingCost, &CReplicationViewNetworked::RecvMsgLoadBalancingCost }
};

const char* CReplicationViewNetworked::CCET_WaitRemoteState::GetName() const
{
	return "WaitRemoteState";
}

EProfiledSubsystem CReplicationViewNetworked::CCET_WaitRemoteState::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CReplicationViewNetworked::CCET_WaitRemoteState::Step(
	EContextViewState contextState,
	unsigned int,
	const CTimeValue& runningTime)
{
	CRY_ASSERT_MESSAGE(
		CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(),
		"Network global lock is not held by this thread/fiber! [File: %s Line: %d Function: %s] ",
		__FILE__,
		__LINE__,
		__FUNCSIG__);
	CRY_ASSERT(!m_pView->IsDying());

	if (contextState <= m_pView->m_remoteState)
	{
		return IContextEstablishTask::EResult::Ok;
	}

	const float errorSeconds = CNetCVars::Get().net_context_establisher_error_seconds;
	if (errorSeconds > 0.0f)
	{
		const CTimeValue timeout(2.0f * errorSeconds);
		if (runningTime > timeout)
		{
			return SDisconnectionInfo(
				eDC_Timeout,
				"%s timed out after %.2f seconds waiting for remote state",
				GetName(),
				static_cast<float>(runningTime.GetSecondsAsDouble()));
		}
	}

	return IContextEstablishTask::EResult::Busy;
}

std::shared_ptr<CReplicationViewNetworked> CReplicationViewNetworked::CreateReplicationViewNetworked(
	CNetChannel* pChannel,
	EHostType remoteHostType)
{
	CReplicationLayer* pReplicationLayer = CNetwork::Get()->GetReplicationLayer();
	if (pReplicationLayer == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "Attempting to create a NetChannel when there is no ReplicationLayer present");
		return nullptr;
	}

	IReplicationModel* pReplicationModel = pReplicationLayer->m_pReplicationModel.get();
	const bool bindAllEntities = !pReplicationModel->IsBindCullingEnabled();
	CReplicationViewNetworked* pRawView = new CReplicationViewNetworked(pChannel, pReplicationModel, remoteHostType, bindAllEntities);
	std::shared_ptr<CReplicationViewNetworked> pView(pRawView, &CReplicationView::ReplicationViewDeleter);

	pReplicationModel->ChangeSubscription(pView, pView->GetReplicationViewEvents());
	CRY_ASSERT(pView->GetLocalState() == eCVS_Initial);
	return pView;
}

CReplicationViewNetworked::CReplicationViewNetworked(
	CNetChannel* pChannel,
	IReplicationModel* pReplicationModel,
	EHostType remoteHostType,
	bool bindAllEntities)
	: CReplicationViewAsyncSpawns(
		CryStringT<char>().Format("%s %s", GetHostTypeAsString(remoteHostType), pChannel->GetRemoteAddressString().c_str()),
		pReplicationModel,
		pChannel->m_connectionId)
	, m_config(&gEnv->pStartupConfig->GetConfig<SReplicationViewNetworkedConfig>())
	, m_connectionInfo(
		pChannel->m_params.m_info.m_sessionGuid,
		pChannel->m_params.m_info.m_serviceId,
		pChannel->GetPlayerGEID(),
		pChannel->m_connectionId,
		GetLocalHostType(),
		remoteHostType,
		pChannel->GetRemoteNetworkNodeId(),
		pChannel->m_params.m_info.m_unitClaimLabel)
	, m_rmq(m_connectionInfo)
	, m_pChannel(pChannel)
	, m_bLocal(pChannel->IsLocal())
	, m_bindAllEntities(bindAllEntities)
	, m_remoteState(eCVS_Initial)
	, m_dirtyList(
		(remoteHostType == EHostType::GameClient || m_bLocal || GetLocalHostType() == EHostType::GameClient)
			? static_cast<size_t>(m_config->dirty_list_max_client.m_value)
			: static_cast<size_t>(m_config->dirty_list_max_server.m_value),
		"")
	, m_nextSendDataDeadline(std::numeric_limits<int64_t>::max())
{
	m_pEstablisher = std::make_unique<CContextEstablisher>("Network", pChannel->m_params.m_info.m_sessionGuid);
}

EHostType CReplicationViewNetworked::GetLocalHostType() const
{
	if (gEnv->bDedicated)
	{
		const SEngineConfigServerMesh& meshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();
		if (gEnv->bIsService || meshConfig.connect_to_hybrid.m_value == 0)
		{
			return EHostType::Replicant;
		}
		return EHostType::GameServer;
	}

	if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
	{
		return EHostType::Replicant;
	}

	return EHostType::GameClient;
}

EHostType CReplicationViewNetworked::GetRemoteHostType() const
{
	return m_connectionInfo.m_remoteHostType;
}

const SDebugServerInfo& CReplicationViewNetworked::GetDebugServerInfo() const
{
	return m_serverInfo;
}

const char* CReplicationViewNetworked::GetProcessName() const
{
	return m_processName.c_str();
}

size_t CReplicationViewNetworked::GetResetDirtyListSize() const
{
	if (m_connectionInfo.m_remoteHostType == EHostType::GameClient || m_bLocal || GetLocalHostType() == EHostType::GameClient)
	{
		return static_cast<size_t>(m_config->dirty_list_keep_client.m_value);
	}
	return static_cast<size_t>(m_config->dirty_list_keep_server.m_value);
}

cig::rmq::ESendResult CReplicationViewNetworked::SendMsg(
	unsigned int msgTypeId,
	bool isReliable,
	size_t estimatedMinMsgBytes,
	const CigTemporaryFunction<void(CSerializedStreamWriter&)>& writeFn,
	CigFixedSizeFunction<24, 0, void(bool)>&& deliveryCallback)
{
	CRY_ASSERT_MESSAGE(
		!m_bLocal,
		"We're trying to remove support for local network messages and views - Please make sure this message doesn't need to be sent locally");

	const bool hasCallback = static_cast<bool>(deliveryCallback);
	cig::rmq::SAddMsgContext msgContext;
	msgContext.m_msgTypeId = msgTypeId;
	msgContext.m_msgDescription = s_netMsgRouter.GetNetMsgTypeName(msgTypeId);
	msgContext.m_writeMsg = &writeFn;
	msgContext.m_sendReliable = isReliable;

	const cig::rmq::ESendResult result = m_rmq.AddMsg(msgContext, estimatedMinMsgBytes, std::move(deliveryCallback));
	if (result == cig::rmq::ESendResult::Dropped)
	{
		if (hasCallback)
		{
			ScheduleMessageCompletionCallbacks();
		}
	}
	else
	{
		ScheduleSendData();
	}

	return result;
}

void CReplicationViewNetworked::ClearAllState()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	CReplicationViewAsyncSpawns::ClearAllState();
	m_dirtyList.Reset(GetResetDirtyListSize());
}

void CReplicationViewNetworked::ScheduleSendAcks()
{
	const uint32_t bit = 1u << static_cast<uint32_t>(CNetScheduler::ESchedulerPhase::SendAcks);
	if ((m_schedulerPhaseMask.fetch_or(bit) & bit) == 0)
	{
		CNetwork::Get()->GetScheduler().QueueJob(
			CNetScheduler::ESchedulerPhase::SendAcks,
			[pWeak = weak_from_this(), bit]()
			{
				if (std::shared_ptr<IReplicationView> pSelf = pWeak.lock())
				{
					CReplicationViewNetworked* pView = static_cast<CReplicationViewNetworked*>(pSelf.get());
					if (!pView->m_bDead)
					{
						pView->m_schedulerPhaseMask.fetch_and(~bit);
						if (pView->m_pChannel != nullptr && pView->m_pChannel->IsConnectionEstablished())
						{
							pView->m_rmq.SendAcks(*pView->m_pChannel);
						}
					}
				}
			});
	}
}

void CReplicationViewNetworked::ScheduleProcessReceivedPackets()
{
	const uint32_t bit = 1u << static_cast<uint32_t>(CNetScheduler::ESchedulerPhase::ProcessReceivedPackets);
	if ((m_schedulerPhaseMask.fetch_or(bit) & bit) == 0)
	{
		CNetwork::Get()->GetScheduler().QueueJob(
			CNetScheduler::ESchedulerPhase::ProcessReceivedPackets,
			[pWeak = weak_from_this(), bit]()
			{
				if (std::shared_ptr<IReplicationView> pSelf = pWeak.lock())
				{
					CReplicationViewNetworked* pView = static_cast<CReplicationViewNetworked*>(pSelf.get());
					if (!pView->m_bDead)
					{
						pView->m_schedulerPhaseMask.fetch_and(~bit);
						const cig::rmq::TMsgDispatchResult dispatchResult = pView->m_rmq.DispatchRecvMsgs(
							[pView](unsigned int msgTypeId, CSerializedStreamReader& reader) -> CigOptionalErrorResult<SDisconnectionInfo>
							{
								return s_netMsgRouter.Dispatch(pView, msgTypeId, reader);
							});
						if (!dispatchResult)
						{
							pView->Disconnect(SDisconnectionInfo(dispatchResult.GetError()));
						}
					}
				}
			});
	}
}

void CReplicationViewNetworked::ScheduleMessageCompletionCallbacks()
{
	const uint32_t bit = 1u << static_cast<uint32_t>(CNetScheduler::ESchedulerPhase::MessageCompletionCallbacks);
	if ((m_schedulerPhaseMask.fetch_or(bit) & bit) == 0)
	{
		CNetwork::Get()->GetScheduler().QueueJob(
			CNetScheduler::ESchedulerPhase::MessageCompletionCallbacks,
			[pWeak = weak_from_this(), bit]()
			{
				if (std::shared_ptr<IReplicationView> pSelf = pWeak.lock())
				{
					CReplicationViewNetworked* pView = static_cast<CReplicationViewNetworked*>(pSelf.get());
					if (!pView->m_bDead)
					{
						pView->m_schedulerPhaseMask.fetch_and(~bit);
						pView->m_rmq.InvokeDeliveryCallbacks();
					}
				}
			});
	}
}

void CReplicationViewNetworked::ScheduleWriteMessages()
{
	const uint32_t bit = 1u << static_cast<uint32_t>(CNetScheduler::ESchedulerPhase::WriteMessages);
	if ((m_schedulerPhaseMask.fetch_or(bit) & bit) == 0)
	{
		CNetwork::Get()->GetScheduler().QueueJob(
			CNetScheduler::ESchedulerPhase::WriteMessages,
			[pWeak = weak_from_this(), bit]()
			{
				if (std::shared_ptr<IReplicationView> pSelf = pWeak.lock())
				{
					CReplicationViewNetworked* pView = static_cast<CReplicationViewNetworked*>(pSelf.get());
					if (!pView->m_bDead)
					{
						pView->m_schedulerPhaseMask.fetch_and(~bit);
						const CigOptionalErrorResult<SDisconnectionInfo> writeResult = pView->WriteMessages();
						if (!writeResult)
						{
							pView->Disconnect(SDisconnectionInfo(writeResult.GetError()));
						}
					}
				}
			});
	}
}

void CReplicationViewNetworked::ScheduleSendData()
{
	const uint32_t bit = 1u << static_cast<uint32_t>(CNetScheduler::ESchedulerPhase::SendData);
	if ((m_schedulerPhaseMask.fetch_or(bit) & bit) == 0)
	{
		CNetwork::Get()->GetScheduler().QueueJob(
			CNetScheduler::ESchedulerPhase::SendData,
			[pWeak = weak_from_this(), bit]()
			{
				if (std::shared_ptr<IReplicationView> pSelf = pWeak.lock())
				{
					CReplicationViewNetworked* pView = static_cast<CReplicationViewNetworked*>(pSelf.get());
					if (!pView->m_bDead)
					{
						pView->m_schedulerPhaseMask.fetch_and(~bit);
						if (pView->m_pChannel != nullptr && pView->m_pChannel->IsConnectionEstablished())
						{
							const CigResult<CTimeValue, SDisconnectionInfo> sendResult = pView->m_rmq.SendPackets(*pView->m_pChannel);
							if (sendResult)
							{
								const CTimeValue nextSendTime = sendResult.GetSuccess();
								if (nextSendTime < pView->m_nextSendDataDeadline)
								{
									pView->m_nextSendDataDeadline = nextSendTime;
									CNetwork::Get()->GetTimer().AddTimer(
										nextSendTime,
										[pTimerWeak = pWeak](CTimeValue)
										{
											if (std::shared_ptr<IReplicationView> pTimerSelf = pTimerWeak.lock())
											{
												CReplicationViewNetworked* pTimerView = static_cast<CReplicationViewNetworked*>(pTimerSelf.get());
												pTimerView->m_nextSendDataDeadline.SetValue(std::numeric_limits<int64_t>::max());
												pTimerView->ScheduleSendData();
											}
										});
								}
							}
							else
							{
								pView->Disconnect(SDisconnectionInfo(sendResult.GetError()));
							}
						}
					}
				}
			});
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::OnPacket(
	CTimeValue asyncRecvTime,
	std::unique_ptr<CPacket> pPacket)
{
	if (m_bDead)
	{
		return {};
	}

	const EPacketType frameType = pPacket->GetFrameType();
	CigOptionalErrorResult<SDisconnectionInfo> result = m_rmq.OnRecvPacket(asyncRecvTime, std::move(pPacket));
	if (result)
	{
		if (frameType == EPacketType::ReplicationData)
		{
			ScheduleSendAcks();
			ScheduleProcessReceivedPackets();
		}
		else if (frameType == EPacketType::ReplicationAck)
		{
			ScheduleMessageCompletionCallbacks();
			ScheduleSendData();
		}
		else
		{
			CRY_ASSERT_MESSAGE(false, "Unexpected packet type %u", static_cast<unsigned int>(frameType));
		}
	}

	return result;
}

void CReplicationViewNetworked::OnWritable()
{
	if (!m_bDead)
	{
		ScheduleSendAcks();
		ScheduleSendData();
	}
}

unsigned int CReplicationViewNetworked::GetReplicationViewEvents(EContextViewState state) const
{
	if (m_bLocal)
	{
		return eRVE_UnstreamableBinds | eRVE_ViewSync;
	}

	CRY_ASSERT(state < eCVS_NUM_STATES);
	unsigned int events = g_asyncSpawnsReplicatedViewEvents[static_cast<size_t>(state)];
	if (GetLocalHostType() == EHostType::Replicant)
	{
		if (m_bindAllEntities && (events & eRVE_StreamableBinds) != 0)
		{
			events |= eRVE_NoBindCulling;
		}
	}
	else
	{
		events |= eRVE_ViewSync;
	}

	if (m_connectionInfo.m_remoteHostType == EHostType::GameServer && state >= eCVS_ReplicateStreamables)
	{
		events |= eRVE_IndependentlyStreamables;
	}

	return events;
}

SNetworkNodeId CReplicationViewNetworked::GetRemoteNetworkNodeId() const
{
	return m_connectionInfo.m_remoteNetworkNodeId;
}

EntityId CReplicationViewNetworked::GetClientPlayerEntityId() const
{
	return m_connectionInfo.m_playerGEID;
}

const char* CReplicationViewNetworked::GetUnitClaimLabel() const
{
	return m_connectionInfo.m_unitClaimLabel.c_str();
}

CigResult<EContextEstablisherTickResult, SDisconnectionInfo> CReplicationViewNetworked::TickEstablisher()
{
	if (m_bDead)
	{
		return EContextEstablisherTickResult::Done;
	}

	if (m_pEstablisher != nullptr && !m_pEstablisher->HasStarted())
	{
		GetEstablishmentOrder();
	}

	return CReplicationView::TickEstablisher();
}

bool CReplicationViewNetworked::IsReadyForAuthority(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	if (!pRepEnt.Get()->TestBoundToView(m_connectionId))
	{
		return false;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt);
	if (!pRepEntView.IsValid())
	{
		CRY_ASSERT_MESSAGE(false, "Replicated Entity is bound but has no view");
		return false;
	}

	return pRepEntView.Get()->GetBindState() == CReplicatedEntityView::EBindState::Bound;
}

void CReplicationViewNetworked::DisconnectImpl(SDisconnectionInfo&& disconnection)
{
	if (m_pChannel != nullptr)
	{
		m_pChannel->Disconnect(std::move(disconnection));
		m_pChannel = nullptr;
	}
}

void CReplicationViewNetworked::OnChannelDestroyed(EDisconnectionCause disconnectionCause)
{
	CNetGlobalLock::SWriteLock globalWriteLock(CNetwork::Get()->GetGlobalLock(), __FUNCSIG__, "");
	if (!m_bDead)
	{
		m_bDead = true;
		UnregisterFromModel(disconnectionCause);
		m_pChannel = nullptr;
	}
}

void CReplicationViewNetworked::OnModelChangedState(EContextViewState state)
{
	const EContextViewState previousMinimumState = std::min(m_localState, m_modelState);

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(113) },
		"ContextEstablisher Model Change State",
		"The Model is changing state meaning views must update their model state. oldState=$$ newState=$$ localState=$$ remoteState=$$ modelState=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
		static_cast<uint8_t>(previousMinimumState),
		static_cast<uint8_t>(state),
		static_cast<uint8_t>(m_localState),
		static_cast<uint8_t>(m_remoteState),
		static_cast<uint8_t>(m_modelState),
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));

	CRY_ASSERT(state < eCVS_NUM_STATES);
	if (m_modelState < state)
	{
		m_modelState = state;
	}

	SendStateChangeToRemoteHost(previousMinimumState);
}

bool CReplicationViewNetworked::IsLocalStateAtOrBeyond(EContextViewState state) const
{
	if (m_connectionInfo.m_remoteHostType == EHostType::GameClient || m_bLocal)
	{
		return m_localState >= state;
	}

	const EContextViewState minState = std::min(m_localState, m_remoteState);
	return minState >= state;
}

void CReplicationViewNetworked::SendStateChangeToRemoteHost(EContextViewState previousMinimumState)
{
	if (m_bLocal)
	{
		return;
	}

	const EContextViewState newMinimumState = std::min(m_localState, m_modelState);
	if (newMinimumState <= previousMinimumState)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"ContextEstablisher Wait For State",
			"Waiting for the NewState to exceed the OldState state before notifying the remote of our state changes. oldState=$$ newState=$$ localState=$$ remoteState=$$ modelState=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			static_cast<uint8_t>(previousMinimumState),
			static_cast<uint8_t>(newMinimumState),
			static_cast<uint8_t>(m_localState),
			static_cast<uint8_t>(m_remoteState),
			static_cast<uint8_t>(m_modelState),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
		"ContextEstablisher Send State Change",
		"Sending state change to remote host. oldState=$$ newState=$$ localState=$$ remoteState=$$ modelState=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
		static_cast<uint8_t>(previousMinimumState),
		static_cast<uint8_t>(newMinimumState),
		static_cast<uint8_t>(m_localState),
		static_cast<uint8_t>(m_remoteState),
		static_cast<uint8_t>(m_modelState),
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));

	SendMsg(
		ENetMsgType::ViewChangeState,
		true,
		1,
		[newMinimumState](CSerializedStreamWriter& writer)
		{
			uint8_t stateValue = static_cast<uint8_t>(newMinimumState);
			SerializedSerialize(writer, "state", stateValue);
		},
		[this, previousMinimumState, newMinimumState](bool delivered)
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
				"ContextEstablisher State Change Delivery Result",
				"Received a delivery notification for a remote state change. delivered=$$ oldState=$$ newState=$$ localState=$$ remoteState=$$ modelState=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				delivered,
				static_cast<uint8_t>(previousMinimumState),
				static_cast<uint8_t>(newMinimumState),
				static_cast<uint8_t>(m_localState),
				static_cast<uint8_t>(m_remoteState),
				static_cast<uint8_t>(m_modelState),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		});
}

void CReplicationViewNetworked::RequestViewSyncForEntity(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	unsigned short dirtyPropertiesFlags)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pRepEnt.IsValid()
		? GetReplicatedEntityView(pRepEnt.Get()->GetEntityId())
		: CigPODWeakPtr<CReplicatedEntityView>();
	if (!pRepEntView.IsValid())
	{
		return;
	}

	if (GetLocalHostType() == EHostType::GameClient)
	{
		dirtyPropertiesFlags &= 0x800u;
	}
	else if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
	{
		dirtyPropertiesFlags &= 0xFF5Eu;
		if (pRepEntView.Get()->GetBindState() == CReplicatedEntityView::EBindState::Bound)
		{
			if ((dirtyPropertiesFlags & 0x10u) == 0)
			{
				dirtyPropertiesFlags &= ~0x0Eu;
			}
		}
	}

	if (dirtyPropertiesFlags != 0)
	{
		ESerializedVariableFilterFlags variableFilterFlags = static_cast<ESerializedVariableFilterFlags>(eSVF_Mask_TypeClientReplicated | eSVF_Type_Persistence);
		if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
		{
			variableFilterFlags = (pRepEntView.Get()->GetBindState() == CReplicatedEntityView::EBindState::Bound)
				? eSVF_Type_Network
				: eSVF_Mask_TypeClientReplicated;
		}

		if (pRepEntView.Get()->SyncDirty(dirtyPropertiesFlags, variableFilterFlags))
		{
			ScheduleWriteMessages();
			MarkEntityDirty(pRepEntView);
		}
	}
}

void CReplicationViewNetworked::CheckForDirtyIndependentBindOverrides()
{
	eastl::vector_map<CigPODWeakPtr<CReplicatedEntityView>, SParentAndTransform, cig::less<CigPODWeakPtr<CReplicatedEntityView>>>::iterator it =
		m_independentBindToPreviousHierarchyPosition.begin();

	while (it != m_independentBindToPreviousHierarchyPosition.end())
	{
		if (!it->first.IsValid())
		{
			it = m_independentBindToPreviousHierarchyPosition.erase(it);
			continue;
		}

		CReplicatedEntityView* pRepEntView = it->first.Get();
		if (pRepEntView->GetBindState() != CReplicatedEntityView::EBindState::Bound)
		{
			++it;
			continue;
		}

		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
		const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt.Get()->GetParent();
		const CigPODWeakPtr<CReplicatedEntityView> pParentView = pParent.IsValid()
			? GetReplicatedEntityView(pParent.Get()->GetEntityId())
			: CigPODWeakPtr<CReplicatedEntityView>();

		if (pParentView.IsValid() && it->second.m_parentId == pParentView.Get()->GetEntityId())
		{
			++it;
			continue;
		}

		SParentAndTransform currentTransform;
		bool hasTransform = false;
		if (pParentView.IsValid() && pParentView.Get()->GetBindState() == CReplicatedEntityView::EBindState::Bound)
		{
			currentTransform.m_transform = pRepEnt.Get()->GetTransform();
			currentTransform.m_parentId = pRepEnt.Get()->GetParentId();
			currentTransform.m_parentAttachId = pRepEnt.Get()->GetParentAttachId();
			hasTransform = true;
		}
		else
		{
			hasTransform = CreateOverriddenParentAndTransformForEntity(pRepEnt, currentTransform);
		}

		if (hasTransform)
		{
			const bool parentChanged = it->second.m_parentId != currentTransform.m_parentId;
			const bool transformChanged = !it->second.m_transform.IsEquivalent(currentTransform.m_transform, 0.05, 0.01);
			if (parentChanged || transformChanged)
			{
				uint16_t dirtyFlags = 0;
				if (parentChanged)
				{
					dirtyFlags |= 0x10u;
				}
				if (transformChanged)
				{
					dirtyFlags |= 0x0Eu;
				}
				pRepEntView->ForceSyncDirty(dirtyFlags);
				MarkEntityDirty(it->first);
				it->second = currentTransform;
			}
		}

		++it;
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::WriteMessages()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_bDead)
	{
		return {};
	}

	if (m_pChannel == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "Attempting to write a message to a networked view without a channel, something has gone wrong");
		m_dirtyList.Reset(0);
		return {};
	}

	if (!m_pChannel->IsConnectionEstablished())
	{
		return {};
	}

	CigOptionalErrorResult<SDisconnectionInfo> baseResult = CReplicationViewAsyncSpawns::WriteMessages();
	if (!baseResult)
	{
		return baseResult;
	}

	CheckForDirtyIndependentBindOverrides();

	unsigned int maxWrites = 0;
	switch (m_connectionInfo.m_remoteHostType)
	{
	case EHostType::Replicant:
		if (m_connectionInfo.m_localHostType == EHostType::GameServer)
		{
			maxWrites = static_cast<unsigned int>(m_config->snaphot_writes_max_server_to_replicant.m_value);
		}
		else if (m_connectionInfo.m_localHostType == EHostType::GameClient)
		{
			maxWrites = static_cast<unsigned int>(m_config->snaphot_writes_max_client_to_replicant.m_value);
		}
		else
		{
			CRY_ASSERT_MESSAGE(false, "Unknown host types local = %u, remote = %u", static_cast<unsigned int>(m_connectionInfo.m_localHostType), static_cast<unsigned int>(m_connectionInfo.m_remoteHostType));
		}
		break;
	case EHostType::GameServer:
		maxWrites = static_cast<unsigned int>(m_config->snaphot_writes_max_to_server.m_value);
		break;
	case EHostType::GameClient:
		maxWrites = static_cast<unsigned int>(m_config->snaphot_writes_max_to_client.m_value);
		break;
	default:
		CRY_ASSERT_MESSAGE(false, "Unknown host types local = %u, remote = %u", static_cast<unsigned int>(m_connectionInfo.m_localHostType), static_cast<unsigned int>(m_connectionInfo.m_remoteHostType));
		break;
	}

	const size_t kStartDirtyListSize = m_dirtyList.Size();
	const size_t maxToWrite = std::min(kStartDirtyListSize, static_cast<size_t>(maxWrites));
	size_t entitiesSent = 0;
	size_t entitiesDiscarded = 0;
	size_t processedCount = 0;

	while (processedCount < kStartDirtyListSize)
	{
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = m_dirtyList[processedCount];
		if (!pRepEntView.IsValid())
		{
			++entitiesDiscarded;
			++processedCount;
			continue;
		}

		CReplicatedEntityView* pView = pRepEntView.Get();
		CRY_ASSERT(pView->IsDirty());

		if (pView->GetActiveProps() == 0 || pView->GetBindState() != CReplicatedEntityView::EBindState::Bound)
		{
			++entitiesDiscarded;
			pView->ClearDirty();
			++processedCount;
			continue;
		}

		if (entitiesSent >= maxToWrite)
		{
			break;
		}

		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
		CRY_ASSERT(pRepEnt.Get()->IsLayoutFinalForHost(GetRemoteHostType()));

		const CSequenceNumber<uint32_t> writeSeq = pView->OnSnapshotWrite();

		SParentAndTransform overriddenParentAndTransform;
		overriddenParentAndTransform.m_transform = pRepEnt.Get()->GetTransform();
		overriddenParentAndTransform.m_parentId = pRepEnt.Get()->GetParentId();
		overriddenParentAndTransform.m_parentAttachId = pRepEnt.Get()->GetParentAttachId();

		if (pView->IsIndependentlyBound())
		{
			const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt.Get()->GetParent();
			const CigPODWeakPtr<CReplicatedEntityView> pParentView = pParent.IsValid()
				? GetReplicatedEntityView(pParent.Get()->GetEntityId())
				: CigPODWeakPtr<CReplicatedEntityView>();
			if (!pParentView.IsValid() || pParentView.Get()->GetBindState() != CReplicatedEntityView::EBindState::Bound)
			{
				CreateOverriddenParentAndTransformForEntity(pRepEnt, overriddenParentAndTransform);
			}
		}

		const cig::rmq::ESendResult sendResult = QueueNetMsg(
			CEntitySnapshotUpdateMsg(pRepEntView, &overriddenParentAndTransform, m_connectionInfo.m_remoteHostType),
			[pRepEntView, sequence = writeSeq](bool delivered)
			{
				if (pRepEntView.IsValid())
				{
					CReplicatedEntityView* pViewPtr = pRepEntView.Get();
					pViewPtr->DecrementInflight();
					uint8_t ackStatusOut = 0;
					if (!pViewPtr->Ack(sequence, delivered, ackStatusOut))
					{
						static_cast<CReplicationViewNetworked*>(pViewPtr->GetView())->MarkEntityDirty(pRepEntView);
					}

					if (pViewPtr->GetActiveProps() != 0 && !pViewPtr->IsDirty() && pViewPtr->GetInflightCount() == 0)
					{
						const CigPODWeakPtr<const CReplicatedEntity> pEntity = pViewPtr->GetReplicatedEntity();
						const CReplicationView* pOwnerView = pViewPtr->GetView();
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(151), static_cast<ETraceTag>(186) },
							"Entity View Unsynced Changes",
							"Entity view left with un-synced changes connection={$$, $$} activeProps=$$ activeVariables=$$ ackStatus=$$ entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pOwnerView->GetConnectionId().m_index, "connectionId"),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pOwnerView->GetConnectionId().m_salt),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewPtr->GetActiveProps(), "activeProps"),
							pViewPtr->HasActiveVariables(),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(ackStatusOut, "ackStatus"),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(pViewPtr->GetEntityId()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity.IsValid() ? pEntity.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity.IsValid() ? pEntity.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
							cigTraceFld_text<cigTraceFldDef_Text>(pEntity.IsValid() ? pEntity.Get()->GetClass()->m_name : "<No Replicated Entity>"),
							pEntity.IsValid() ? pEntity.Get()->GetClassCRC() : 0u);
					}
				}
			});

		if (sendResult != cig::rmq::ESendResult::None)
		{
			if (sendResult == cig::rmq::ESendResult::QueuedButBackoff)
			{
				++entitiesSent;
				++processedCount;
				pView->ClearDirty();
			}
			break;
		}

		++entitiesSent;
		pView->ClearDirty();
		++processedCount;
	}

	CRY_ASSERT_MESSAGE(
		kStartDirtyListSize == m_dirtyList.Size(),
		"Should not be adding to m_dirtyList in parallel to processing it");

	size_t entitiesKept = 0;
	if (processedCount != kStartDirtyListSize)
	{
		CIG_PROFILE_SCOPE("Move unprocessed entries");
		entitiesKept = kStartDirtyListSize - processedCount;
		std::memmove(m_dirtyList.Data(), m_dirtyList.Data() + processedCount, entitiesKept * sizeof(CigPODWeakPtr<CReplicatedEntityView>));
	}

	CRY_ASSERT(kStartDirtyListSize == entitiesSent + entitiesKept + entitiesDiscarded);
	m_dirtyList.PopBack(kStartDirtyListSize - entitiesKept);

	if (m_dirtyList.Size() != 0)
	{
		ScheduleWriteMessages();
	}
	else
	{
		m_dirtyList.Reset(GetResetDirtyListSize());
	}

	CIG_PROFILE_APPEND_TAG_INTEGER("size: ", static_cast<uint64_t>(kStartDirtyListSize));
	CIG_PROFILE_APPEND_TAG_INTEGER("sent: ", static_cast<uint64_t>(entitiesSent));
	CIG_PROFILE_APPEND_TAG_INTEGER("kept: ", static_cast<uint64_t>(entitiesKept));
	CIG_PROFILE_APPEND_TAG_INTEGER("discarded: ", static_cast<uint64_t>(entitiesDiscarded));

	SendTestMessages();
	return {};
}

void CReplicationViewNetworked::GetEstablishmentOrder()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT(m_localState == eCVS_Initial);
	CRY_ASSERT(m_pEstablisher);

	const EHostType localHostType = GetLocalHostType();
	m_pEstablisher->AddTaskAtStartWithoutTimeOut(eCVS_Initial, _smart_ptr<IContextEstablishTask>(new CCET_WaitForConnectionEstablished(this)));
	m_pEstablisher->AddTask(eCVS_Initial, _smart_ptr<IContextEstablishTask>(new CCET_NotifyConnectionEstablished(m_pReplicationModel, this)));

	if (!m_bLocal)
	{
		m_pEstablisher->AddTask(eCVS_Initial, _smart_ptr<IContextEstablishTask>(new CCET_SendGameHashesForCheck(this)));

		if (localHostType == EHostType::Replicant)
		{
			if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
			{
				m_pEstablisher->AddTask(eCVS_Initial, _smart_ptr<IContextEstablishTask>(new CCET_ShareGameContextInfo(this)));
			}
			m_pEstablisher->AddTask(eCVS_ChangeServer, _smart_ptr<IContextEstablishTask>(new CCET_ShareShardInfo(this)));
			if (CNetCVars::Get().net_territory_register_server_only_on_ready_for_streaming <= 0)
			{
				AddSendSetDebugTerritoryName(m_pEstablisher.get(), eCVS_ReplicateUniverseRoot, m_pReplicationModel, this);
			}
		}
		else
		{
			if (localHostType == EHostType::GameServer && m_connectionInfo.m_remoteHostType == EHostType::Replicant)
			{
				m_pEstablisher->AddTask(eCVS_Initial, _smart_ptr<IContextEstablishTask>(new CCET_SendProcessInfo(this)));
			}
			m_pEstablisher->AddTask(eCVS_ChangeServer, _smart_ptr<IContextEstablishTask>(new CCET_WaitForShardInfo(this)));
		}

		if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
		{
			const bool excludeServerOnly = (m_connectionInfo.m_remoteHostType == EHostType::GameClient);
			AddBindRootUnstreamables(m_pEstablisher.get(), eCVS_ReplicateUniverseRoot, this, excludeServerOnly);
			AddBindSolarSystemRoot(m_pEstablisher.get(), eCVS_ReplicateSolarSystem, this, excludeServerOnly);
			AddBindSolarSystemUnstreamables(m_pEstablisher.get(), eCVS_ReplicateUnstreamables, this, excludeServerOnly);

			if (m_connectionInfo.m_remoteHostType == EHostType::GameServer)
			{
				AddServerReadyForStreaming(m_pEstablisher.get(), eCVS_ReplicateStreamables, m_pReplicationModel, this);
			}

			if (localHostType == EHostType::Replicant && CNetCVars::Get().net_territory_register_server_only_on_ready_for_streaming >= 1)
			{
				AddSendSetDebugTerritoryName(m_pEstablisher.get(), eCVS_ReplicateStreamables, m_pReplicationModel, this);
			}

			if (m_bindAllEntities)
			{
				AddBindAllStreamableEntities(m_pEstablisher.get(), eCVS_ReplicateStreamables, this, excludeServerOnly);
			}
		}

		if (m_connectionInfo.m_remoteHostType == EHostType::GameServer)
		{
			m_pEstablisher->AddTask(eCVS_ReadyToStream, _smart_ptr<IContextEstablishTask>(new CCET_NotifyServerReady()));
			AddServerStartupFinished(m_pEstablisher.get(), eCVS_InGame, m_pReplicationModel, this);
		}

		if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
		{
			m_pEstablisher->AddTask(eCVS_UnstowPlayer, _smart_ptr<IContextEstablishTask>(new CCET_SendExistingPlayerAuthority(m_pReplicationModel, this)));

			if (gEnv->bIsService || CNetCVars::Get().net_enable_new_player_unstow_flow != 0)
			{
				std::shared_ptr<SPlayerUnstowData> pUnstowData = std::make_shared<SPlayerUnstowData>();
				pUnstowData->m_playerId = m_connectionInfo.m_playerGEID;
				m_pEstablisher->AddTask(eCVS_WaitForAsyncSpawns, _smart_ptr<IContextEstablishTask>(new CCET_RequestESSBindings(this)));
				AddRequestPlayerLocation(m_pEstablisher.get(), eCVS_UnstowPlayer, m_pReplicationModel, pUnstowData);
				m_pEstablisher->AddTask(eCVS_UnstowPlayer, _smart_ptr<IContextEstablishTask>(new CCET_ResolvePlayerLocation(this, m_pReplicationModel, pUnstowData)));
				m_pEstablisher->AddTask(eCVS_UnstowPlayer, _smart_ptr<IContextEstablishTask>(new CCET_VerifyMeshReadyForPlayer(m_pReplicationModel, this)));
			}

			m_pEstablisher->AddTask(eCVS_ReplicateStreamables, _smart_ptr<IContextEstablishTask>(new CCET_CreatePlayerStreamingBubble(m_pReplicationModel, this, m_connectionInfo.m_playerGEID)));
			m_pEstablisher->AddTask(eCVS_WaitForAsyncSpawns, _smart_ptr<IContextEstablishTask>(new CCET_GrantPlayerOwnedTokens(m_pReplicationModel, this)));
		}
	}

	if (localHostType != EHostType::GameServer)
	{
		if (m_connectionInfo.m_remoteHostType != EHostType::GameClient || CNetCVars::Get().net_enable_new_player_unstow_flow == 0)
		{
			if (CGameContextProxy* pGameContextProxy = m_pReplicationModel->GetGameContextProxy())
			{
				pGameContextProxy->InitChannelEstablishmentTasks(
					m_pEstablisher.get(),
					m_pChannel->m_params.m_info,
					m_connectionId,
					m_pChannel->IsLocal(),
					m_connectionInfo.m_remoteHostType != EHostType::Replicant);
			}
		}
	}

	if (!m_bLocal && localHostType != EHostType::Replicant)
	{
		m_pEstablisher->AddTask(eCVS_WaitForAsyncSpawns, _smart_ptr<IContextEstablishTask>(new CCET_WaitForServerClock()));
	}

	AddViewChangeStates(m_pEstablisher.get(), this);

	if (!m_bLocal)
	{
		for (uint8_t stateValue = static_cast<uint8_t>(eCVS_ResetEntitySystem); stateValue < static_cast<uint8_t>(eCVS_InGame); ++stateValue)
		{
			const EContextViewState state = static_cast<EContextViewState>(stateValue);
			if (m_pEstablisher->HasTaskForState(state))
			{
				m_pEstablisher->AddTaskAtStartWithoutTimeOut(state, _smart_ptr<IContextEstablishTask>(new CCET_WaitRemoteState(this)));
			}
		}
		m_pEstablisher->AddTaskAtStartWithoutTimeOut(eCVS_InGame, _smart_ptr<IContextEstablishTask>(new CCET_WaitRemoteState(this)));
	}
}

void CReplicationViewNetworked::OnClientReadyToRequestESSBindings()
{
	m_pReplicationModel->OnClientReadyToRequestESSBindings(m_connectionInfo.m_playerGEID);
}

void CReplicationViewNetworked::NotifyModelOfStateChange(EContextViewState nextState)
{
	const EContextViewState previousMinimumState = std::min(m_localState, m_modelState);

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
		"ContextEstablisher View Change State",
		"The View is changing state meaning the view must notify the model of its state change. oldState=$$ newState=$$ localState=$$ remoteState=$$ modelState=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
		static_cast<uint8_t>(previousMinimumState),
		static_cast<uint8_t>(nextState),
		static_cast<uint8_t>(m_localState),
		static_cast<uint8_t>(m_remoteState),
		static_cast<uint8_t>(m_modelState),
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));

	CRY_ASSERT(nextState < eCVS_NUM_STATES);
	if (m_localState < nextState || m_localState == eCVS_Initial)
	{
		m_localState = nextState;
		if (m_pReplicationModel != nullptr)
		{
			m_pReplicationModel->ChangeSubscription(shared_from_this(), GetReplicationViewEvents());
		}
	}

	SendStateChangeToRemoteHost(previousMinimumState);
}

bool CReplicationViewNetworked::Bind(
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (GetLocalHostType() != EHostType::Replicant)
	{
		return false;
	}

	const unsigned int batchId = m_nextBatchId;
	const size_t previousStreamablesCount = m_streamablesBoundCount;
	if (!CReplicationViewAsyncSpawns::Bind(bindGroup))
	{
		return false;
	}

	std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator it = m_sendingBindBatches.m_waitAsyncSpawns.find(batchId);
	if (it != m_sendingBindBatches.m_waitAsyncSpawns.end())
	{
		SendBindBatchBegin(batchId);
		const std::shared_ptr<SBindBatchData>& pBatchData = it->second;
		for (const CigPODWeakPtr<CReplicatedEntityView>& pRepEntView : pBatchData->m_replicatedEntityViewList)
		{
			CReplicatedEntityView* pView = pRepEntView.Get();
			CRY_ASSERT(!pView->IsIndependentlyBound());
			pView->SetStreamingBound();

			const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
			SParentAndTransform parentAndTransform;
			parentAndTransform.m_transform = pRepEnt.Get()->GetTransform();
			parentAndTransform.m_parentId = pRepEnt.Get()->GetParentId();
			parentAndTransform.m_parentAttachId = pRepEnt.Get()->GetParentAttachId();

			SendBindBatchAddBind(batchId, pRepEntView, parentAndTransform);
		}
		SendBindBatchWaitingForAsyncSpawns(batchId);

		if (previousStreamablesCount == 0 && m_streamablesBoundCount != 0)
		{
			m_pReplicationModel->OnViewFirstBind(shared_from_this());
		}
	}

	return true;
}

bool CReplicationViewNetworked::Unbind(
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup)
{
	return UnbindInternal(bindGroup);
}

bool CReplicationViewNetworked::UnbindInternal(
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& bindGroup)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (GetLocalHostType() != EHostType::Replicant)
	{
		return false;
	}

	const unsigned int batchId = m_nextBatchId++;
	const size_t previousStreamablesCount = m_streamablesBoundCount;
	if (!CReplicationViewAsyncSpawns::Unbind(bindGroup))
	{
		return false;
	}

	if (bindGroup.empty() || bindGroup.front().empty())
	{
		return true;
	}

	SMsgUnbindBatch batchData;
	batchData.m_batchId = batchId;
	ENetMsgType nextMsgType = ENetMsgType::UnbindBatchBegin;

	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& group : bindGroup)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : group)
		{
			const CReplicatedEntity* pEntity = pRepEnt.Get();
			if ((pEntity->GetFlags() & (ENTITY_FLAG_REPLICATION_ROOT | ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED)) == ENTITY_FLAG_REPLICATION_ROOT
				&& pEntity->TestBoundToView(m_connectionId))
			{
				if (batchData.m_entities.size() == 15)
				{
					CViewNetMsg<SMsgUnbindBatch> unbindMsg(nextMsgType, batchData);
					if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
					{
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
							"Send Unbind Batch",
							"$$($$) - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
							cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(unbindMsg.GetMsgTypeId())),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(unbindMsg.GetMsgTypeId()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId),
							cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
							cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
							cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
					}

					QueueNetMsg(std::move(unbindMsg));
					batchData.m_entities.clear();
					nextMsgType = ENetMsgType::UnbindBatchAddUnbind;
					batchData.m_batchId = batchId;
				}

				if (batchData.m_entities.size() < 15)
				{
					batchData.m_entities.push_back(pEntity->GetEntityId());
				}
				else
				{
					CRY_ASSERT_MESSAGE(false, "CFixedEntityIdVector::push_back() failing as array of size %u is full - NOT adding element", 15u);
				}

				if (pEntity->HasFlags(ENTITY_FLAG_PLAYER)
					&& (m_connectionInfo.m_remoteHostType == EHostType::GameServer || m_connectionInfo.m_playerGEID == pEntity->GetEntityId()))
				{
					const CigPODWeakPtr<const CReplicatedEntity> pParent = pEntity->GetParent();
					const EntityId parentEntityId = pParent.IsValid() ? pParent.Get()->GetEntityId() : pEntity->GetParentId();
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
						"Send Unbind Batch Add Player",
						"Unbind Batch Add sent for player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
						cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId),
						cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
						cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
						cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
						cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetParentAttachId()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetFlags(), "Flags"),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
				}

				if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
				{
					cigTrace(
						static_cast<ESeverity>(7),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
						"Send Unbind Batch Add Entity",
						"$$($$) for entity - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
						cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(nextMsgType)),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(nextMsgType),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId),
						cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
						cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
						cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
						cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()));
				}
			}
		}
	}

	ENetMsgType finalMsgType = nextMsgType;
	if (nextMsgType == ENetMsgType::UnbindBatchBegin)
	{
		if (batchData.m_entities.empty())
		{
			return true;
		}
		finalMsgType = ENetMsgType::UnbindBatch;
	}
	else
	{
		finalMsgType = ENetMsgType::UnbindBatchEnd;
	}

	CViewNetMsg<SMsgUnbindBatch> unbindMsg(finalMsgType, batchData);

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Unbind Batch",
			"$$($$) - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(unbindMsg.GetMsgTypeId())),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(unbindMsg.GetMsgTypeId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	QueueNetMsg(std::move(unbindMsg));

	if (previousStreamablesCount != 0 && m_streamablesBoundCount == 0)
	{
		m_pReplicationModel->OnViewLastUnbind(shared_from_this());
	}

	return true;
}

bool CReplicationViewNetworked::BindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEntToBind)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (GetLocalHostType() != EHostType::Replicant)
	{
		return false;
	}

	if (!pRepEntToBind.Get()->HasFlags(ENTITY_FLAG_INDEPENDENTLY_STREAMABLE))
	{
		return false;
	}

	SParentAndTransform overriddenTransform;
	if (!CreateOverriddenParentAndTransformForEntity(pRepEntToBind, overriddenTransform))
	{
		return false;
	}

	if (GetReplicatedEntityView(pRepEntToBind).IsValid())
	{
		return false;
	}

	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> bindGroup
	{
		eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(&pRepEntToBind, 1)
	};

	const unsigned int batchId = m_nextBatchId;
	if (!CReplicationViewAsyncSpawns::Bind(bindGroup))
	{
		return false;
	}

	std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator it = m_sendingBindBatches.m_waitAsyncSpawns.find(batchId);
	if (it != m_sendingBindBatches.m_waitAsyncSpawns.end())
	{
		SendBindBatchBegin(batchId);
		const std::shared_ptr<SBindBatchData>& pBatchData = it->second;
		CRY_ASSERT_MESSAGE(
			pBatchData->m_replicatedEntityViewList.size() == 1,
			"There should only ever be one entity in an independent bind, all but the first entity will be ignored");

		const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pBatchData->m_replicatedEntityViewList.front();
		CReplicatedEntityView* pView = pRepEntView.Get();
		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
		CRY_ASSERT(!pView->IsStreamingBound());
		pView->SetIndependentlyBound();

		if (!ShouldBlockBindBatch(*pView))
		{
			CRY_ASSERT(pView->GetBlockedBindBatch().lock() == pBatchData);
			pView->SetBlockedBindBatch(std::weak_ptr<SBindBatchData>());
			--pBatchData->m_numReplicatedEntitiesNotReady;
		}

		SParentAndTransform usedParentAndTransform = overriddenTransform;
		const CigPODWeakPtr<CReplicatedEntityView> pParentView = GetReplicatedEntityView(pRepEnt.Get()->GetParent());
		if (pParentView.IsValid() && pParentView.Get()->GetBindState() == CReplicatedEntityView::EBindState::Bound)
		{
			usedParentAndTransform.m_transform = pRepEnt.Get()->GetTransform();
			usedParentAndTransform.m_parentId = pRepEnt.Get()->GetParentId();
			usedParentAndTransform.m_parentAttachId = pRepEnt.Get()->GetParentAttachId();
		}

		SendBindBatchAddBind(batchId, pRepEntView, usedParentAndTransform);
		m_independentBindToPreviousHierarchyPosition.insert(eastl::make_pair(pRepEntView, usedParentAndTransform));

		const CReplicatedEntity* pEntity = pRepEnt.Get();
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Independent Bind",
			"Bind independently streamable entity - batch=$$ serverLayout=$$ clientLayout=$$ serverFinal=$$ clientFinal=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetServerLayoutHash()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClientLayoutHash()),
			pEntity->IsServerLayoutFinal(),
			pEntity->IsClientLayoutFinal(),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()));

		SendBindBatchWaitingForAsyncSpawns(batchId);
	}

	return true;
}

bool CReplicationViewNetworked::UnbindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEntToUnbind)
{
	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pRepEntToUnbind.IsValid()
		? GetReplicatedEntityView(pRepEntToUnbind.Get()->GetEntityId())
		: CigPODWeakPtr<CReplicatedEntityView>();

	if (pRepEntView.IsValid())
	{
		if (!pRepEntView.Get()->IsIndependentlyBound())
		{
			CRY_ASSERT_MESSAGE(false, "Independent unbind for streaming bound entity");
			return false;
		}
		m_independentBindToPreviousHierarchyPosition.erase(pRepEntView);
	}

	const CReplicatedEntity* pEntity = pRepEntToUnbind.Get();
	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129) },
		"Send Independent Unbind",
		"Unbind independently streamable entity - serverLayout=$$ clientLayout=$$ serverFinal=$$ clientFinal=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetServerLayoutHash()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClientLayoutHash()),
		pEntity->IsServerLayoutFinal(),
		pEntity->IsClientLayoutFinal(),
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
		cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()));

	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> bindGroup
	{
		eastl::span<CigPODWeakPtr<const CReplicatedEntity>>(&pRepEntToUnbind, 1)
	};
	return UnbindInternal(bindGroup);
}


bool CReplicationViewNetworked::CreateOverriddenParentAndTransformForEntity(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	SParentAndTransform& parentAndTransformOut) const
{
	QuatTS_tpl<double> accumTransform(IDENTITY);
	CigPODWeakPtr<const CReplicatedEntity> pCurRepEnt = pRepEnt;

	while (pCurRepEnt.IsValid())
	{
		const CReplicatedEntity* pCurEntity = pCurRepEnt.Get();
		if (pCurEntity->IsUniverseRoot())
		{
			break;
		}

		if (pCurEntity->HasFlags(ENTITY_FLAG_INDEPENDENTLY_STREAMABLE))
		{
			const CigPODWeakPtr<CReplicatedEntityView> pParentView = GetReplicatedEntityView(pCurEntity->GetEntityId());
			if (pParentView.IsValid() && pParentView.Get()->GetBindState() == CReplicatedEntityView::EBindState::Bound)
			{
				break;
			}
		}

		accumTransform = pCurEntity->GetTransform() * accumTransform;
		pCurRepEnt = pCurEntity->GetParent();
	}

	if (!pCurRepEnt.IsValid())
	{
		const CReplicatedEntity* pEntity = pRepEnt.Get();
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135), static_cast<ETraceTag>(52) },
			"Invalid Subhierarchy (Independently Streamable Override)",
			"Encountered invalid subhierarchy while overriding independently streamable parent/transform. entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()));
		return false;
	}

	CRY_ASSERT_MESSAGE(
		!pCurRepEnt.Get()->IsUniverseRoot(),
		"Reached universe root without finding a safe overriden parent. This could mean that independently streamable entities are binding too early");

	if (!accumTransform.IsValid())
	{
		const CReplicatedEntity* pEntity = pRepEnt.Get();
		const CReplicatedEntity* pParentEntity = pCurRepEnt.Get();
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52) },
			"Invalid Overriden Transform",
			"The transform of an overriden parent is not valid. InvalidTransform=[$$], ChildEntity[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$] OverridenParent[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$] ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			accumTransform,
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pParentEntity->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pParentEntity->GetLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pParentEntity->GetLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pParentEntity->GetClass()->m_name),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pParentEntity->GetClassCRC()),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		accumTransform.SetIdentity();
	}

	parentAndTransformOut.m_transform = accumTransform;
	parentAndTransformOut.m_parentId = pCurRepEnt.Get()->GetEntityId();
	parentAndTransformOut.m_parentAttachId = 1186995890u;
	return true;
}

void CReplicationViewNetworked::Stow(
	CigPODWeakPtr<const CReplicatedEntity> pStowedRoot,
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities,
	const SStowRequest& stowRequest)
{
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> entitiesToUnbind
	{
		destroyEntities
	};
	UnbindInternal(entitiesToUnbind);
}

void CReplicationViewNetworked::Bury(
	CigPODWeakPtr<const CReplicatedEntity> pBuriedRoot,
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities)
{
	const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> entitiesToUnbind
	{
		destroyEntities
	};
	UnbindInternal(entitiesToUnbind);
}

void CReplicationViewNetworked::SendTestMessages()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_bDead)
	{
		return;
	}

	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const double bandwidthBytesPerSec = static_cast<double>(CNetCVars::Get().net_test_msg_bandwidth_limit) * 0.125;

	if (bandwidthBytesPerSec > 0.0)
	{
		const double dt = (now - m_testMsgSender.m_lastSendAsyncTime).GetSecondsAsDouble();
		double bytesAvailable = std::min(bandwidthBytesPerSec, dt * bandwidthBytesPerSec + m_testMsgSender.m_bytesAccumulator);

		int minSize = std::max(0, CNetCVars::Get().net_test_msg_min_size);
		int maxSize = std::max(0, CNetCVars::Get().net_test_msg_max_size);
		if (maxSize < minSize)
		{
			std::swap(minSize, maxSize);
		}

		const uint32_t sizeRange = static_cast<uint32_t>(maxSize - minSize);
		const bool bReliable = CNetCVars::Get().net_test_msg_reliable != 0;

		CMTRand_int32 random;
		random.seed(static_cast<unsigned int>(CryGetTicks()));

		while (bytesAvailable > 0.0)
		{
			const uint32_t msgPayloadBytes = static_cast<uint32_t>(minSize) + static_cast<uint32_t>((static_cast<uint64_t>(sizeRange) * random.rand_int32()) >> 32);

			const cig::rmq::ESendResult sendResult = SendMsg(
				static_cast<unsigned int>(ENetMsgType::TestMessage),
				bReliable,
				msgPayloadBytes,
				[msgPayloadBytes, &random](CSerializedStreamWriter& writer)
				{
					uint32_t msgBytesRemaining = msgPayloadBytes;
					uint32_t hash = 2166136261u;
					CBitStream& stream = writer.GetStream();

					while (msgBytesRemaining > 8u)
					{
						const uint32_t randValue = random.rand_int32();
						stream.WriteAlignedUInt32(randValue);
						hash = 16777619u * (hash ^ randValue);
						msgBytesRemaining -= 4u;
					}

					uint32_t randTail = random.rand_int32();
					while (msgBytesRemaining > 4u)
					{
						const uint8_t byteVal = static_cast<uint8_t>(randTail);
						stream.WriteAlignedUInt8(byteVal);
						hash = 16777619u * (hash ^ byteVal);
						randTail >>= 8;
						--msgBytesRemaining;
					}

					if (msgBytesRemaining == 4u)
					{
						stream.WriteAlignedUInt32(hash);
					}
					else
					{
						CRY_ASSERT(msgPayloadBytes < sizeof(hash));
						CRY_ASSERT(msgBytesRemaining == msgPayloadBytes);
						while (msgBytesRemaining > 0u)
						{
							stream.WriteAlignedUInt8(static_cast<uint8_t>(randTail));
							randTail >>= 8;
							--msgBytesRemaining;
						}
					}
				},
				CigFixedSizeFunction<24, 0, void(bool)>());

			if (sendResult == cig::rmq::ESendResult::Dropped)
			{
				break;
			}

			bytesAvailable -= static_cast<double>(msgPayloadBytes);
			m_testMsgSender.m_bytesAccumulator = bytesAvailable;
			m_testMsgSender.m_lastSendAsyncTime = now;
		}
	}
	else
	{
		m_testMsgSender.m_lastSendAsyncTime = now;
		m_testMsgSender.m_bytesAccumulator = 0.0;
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgTestMessage(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CBitStream& stream = reader.GetStream();
	const uint32_t totalBytes = static_cast<uint32_t>((stream.GetCapacity() - stream.GetBitPos()) >> 3);
	const uint32_t hashBytes = totalBytes > 4u ? 4u : 0u;
	uint32_t bytesToRead = totalBytes;
	uint32_t hash = 2166136261u;

	while (bytesToRead > hashBytes + 4u)
	{
		uint32_t value = 0;
		stream.ReadAlignedUInt32(value);
		bytesToRead -= 4u;
		hash = 16777619u * (hash ^ value);
	}

	while (bytesToRead > hashBytes)
	{
		uint8_t byteVal = 0;
		stream.ReadAlignedUInt8(byteVal);
		bytesToRead -= 1u;
		hash = 16777619u * (hash ^ byteVal);
	}

	if (totalBytes > 4u)
	{
		CRY_ASSERT(bytesToRead == hashBytes);
		uint32_t hashReceived = 0;
		stream.ReadAlignedUInt32(hashReceived);
		CRY_ASSERT(hash == hashReceived);
	}

	CRY_ASSERT(!reader.GetStream().GetOverflowed());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendForceRebindEntity(EntityId entityId)
{
	if (m_bDead)
	{
		return;
	}

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::ForceRebindEntity),
		true,
		sizeof(EntityId),
		[entityId](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", entityId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgForceRebindEntity(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (GetLocalHostType() != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30054,
			"Only replicants should receive %s(%u) - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId targetEntity;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "EntityId", targetEntity);
	m_pReplicationModel->RecvDebugForceRebindEntity(targetEntity, weak_from_this());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}


void CReplicationViewNetworked::SendDebugServerInfo(const SDebugServerInfo& serverInfo)
{
	CRY_ASSERT(GetLocalHostType() != EHostType::GameClient);
	if (!m_bDead)
	{
		QueueNetMsg(CDebugServerInfoMsg(serverInfo, m_connectionInfo.m_remoteHostType));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgDebugServerInfo(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	const EHostType localHostType = GetLocalHostType();
	CRY_ASSERT(localHostType != EHostType::GameServer);

	if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
	{
		return SDisconnectionInfo(
			30055,
			"%s(%u) sent from a remote host that is a client - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 13u);

	SSerializedMetaData<CTimeValue>::AcceptVisitor(reader, "LastFrameTime", m_serverInfo.m_lastFrameTime);
	if (localHostType == EHostType::GameClient)
	{
		stream.ReadVarInt(m_serverInfo.m_shardPlayerCount);
		stream.ReadVarInt(m_serverInfo.m_serverPlayerCount);
	}

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 14u);

	m_pReplicationModel->RecvDebugServerInfo(this, m_serverInfo);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendDebugAuthorityChangeInfo(const eastl::string_view& authorityProcessName)
{
	if (GetLocalHostType() == EHostType::Replicant && !m_bDead)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::DebugAuthorityChangeInfo),
			true,
			authorityProcessName.size() + 1,
			[&authorityProcessName](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<eastl::string_view>::AcceptVisitor(writer, "serverName", authorityProcessName);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgDebugAuthorityChangeInfo(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::GameClient);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that is a not a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CryStringT<char> authorityProcessName;
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "serverName", authorityProcessName);
	m_pReplicationModel->RecvDebugAuthorityChangeInfo(this, authorityProcessName);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendProcessInfo(const eastl::string_view& processName)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::ProcessInfo),
		true,
		1u,
		[processName](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<eastl::string_view>::AcceptVisitor(writer, "processName", processName);
		});
}

void CReplicationViewNetworked::SendGameContextInfo(const char* szMapName, const char* szGameRules)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);
	if (!m_bDead)
	{
		const SNetworkNodeId localNodeId = CNetwork::Get()->GetLocalNetworkNodeId();
		QueueNetMsg(CGameContextInfoMsg(localNodeId, CryStringT<char>(szMapName), CryStringT<char>(szGameRules)));
	}
}

void CReplicationViewNetworked::SendShardInfo()
{
	CRY_ASSERT(GetLocalHostType() != EHostType::GameClient);
	if (!m_bDead)
	{
		CryStackStringT<char, 512> shardId;
		CryStackStringT<char, 512> shardName;
		if (gEnv->HasShardId())
		{
			shardId = gEnv->m_sShardId;
			shardName = gEnv->m_sShardName;
		}
		CRY_ASSERT(!shardId.empty());
		QueueNetMsg(CShardInfoMsg(CryStringT<char>(shardId.c_str()), CryStringT<char>(shardName.c_str())));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgShardInfo(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CRY_ASSERT(GetLocalHostType() != EHostType::Replicant);

	CryStringT<char> shardId;
	CryStringT<char> shardName;

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 15u);

	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "shardId", shardId);
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "shardName", shardName);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 16u);

	gEnv->pSystem->OnConnectToShard(shardId.c_str(), shardName.c_str());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgViewChangeState(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	EContextViewState newState = eCVS_Initial;
	reader.GetStream().ReadAligned(&newState, sizeof(newState));

	if (m_remoteState >= newState)
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"ContextEstablisher Remote Change State Failed",
			"Remote host changed state but we didn't because our remote state is equal or ahead of the remote state. newState=$$ localState=$$ remoteState=$$ modelState=$$ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			static_cast<uint8_t>(newState),
			static_cast<uint8_t>(m_localState),
			static_cast<uint8_t>(m_remoteState),
			static_cast<uint8_t>(m_modelState),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"ContextEstablisher Remote Change State Success",
			"Remote host changed state. newState=$$ localState=$$ remoteState=$$ modelState=$$ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			static_cast<uint8_t>(newState),
			static_cast<uint8_t>(m_localState),
			static_cast<uint8_t>(m_remoteState),
			static_cast<uint8_t>(m_modelState),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		m_remoteState = newState;
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendStowRequest(EntityId entityId, SStowRequest&& stowRequest)
{
	const CigPODWeakPtr<CReplicatedEntityView> pRootEntView = GetReplicatedEntityView(entityId);
	if (pRootEntView.IsValid())
	{
		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRootEntView.Get()->GetReplicatedEntity();
		if (pRepEnt.IsValid())
		{
			const CReplicatedEntity* pEntity = pRepEnt.Get();
			const CigPODWeakPtr<const CReplicatedEntity> pParentEnt = pEntity->GetParent();
			const CReplicatedEntity* pParent = pParentEnt.Get();
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(166) },
				"Send Stow Request (RepViewNet)",
				"Stowing entity - Stowing[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$] Parent[entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$] ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
				cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pParent->GetEntityId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pParent->GetLookupId().GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pParent->GetLookupId().GetSalt()),
				cigTraceFld_text<cigTraceFldDef_Text>(pParent->GetClass()->m_name),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pParent->GetClassCRC()),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));

			if (pRootEntView.Get()->IsDirty())
			{
				const std::shared_ptr<IReplicationView> pAuthority = pRepEnt.Get()->GetAuthoritativeHost().lock();
				if (pAuthority != nullptr && pAuthority->GetConnectionId() == SConnectionId::LocalGameConnectionId())
				{
					SendEntitySnapshotFlush(pRootEntView);
				}
			}

			pEntity->ForEachChildRecursive(
				[this](CigPODWeakPtr<const CReplicatedEntity> pChildRepEnt) -> bool
				{
					const CigPODWeakPtr<CReplicatedEntityView> pEntView = GetReplicatedEntityView(pChildRepEnt);
					if (pEntView.Get()->IsDirty())
					{
						const std::shared_ptr<IReplicationView> pAuthority = pChildRepEnt.Get()->GetAuthoritativeHost().lock();
						if (pAuthority != nullptr && pAuthority->GetConnectionId() == SConnectionId::LocalGameConnectionId())
						{
							SendEntitySnapshotFlush(pEntView);
						}
					}
					return true;
				});
		}
	}

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::StowRequest),
		true,
		0x3Au,
		[entityId, &stowRequest](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "rootEntityId", entityId);
			SSerializedMetaData<SStowRequest>::VisitStruct(writer, stowRequest);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgStowRequest(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId rootEntityId;
	SStowRequest stowRequest;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "rootEntityId", rootEntityId);
	SSerializedMetaData<SStowRequest>::VisitStruct(reader, stowRequest);
	m_pReplicationModel->RecvStowRequest(rootEntityId, std::move(stowRequest));
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendBuryRequest(EntityId entityId)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BuryRequest),
		true,
		12u,
		[entityId](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", entityId);
			SSerializedMetaData<STraceId>::VisitStruct(writer, STraceScope::GetTraceId());
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBuryRequest(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	STraceId traceId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "entityId", entityId);
	SSerializedMetaData<STraceId>::VisitStruct(reader, traceId);

	const bool pushedTrace = !traceId.IsEmpty();
	if (pushedTrace)
	{
		STraceScope::Push(traceId);
	}

	m_pReplicationModel->RecvBuryRequest(entityId);

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendBindIndependentlyStreamableEntityToPlayer(
	const EntityId entityId,
	const EntityId playerId)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BindIndependentlyStreamableEntityToPlayer),
		true,
		16u,
		[entityId, playerId](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", playerId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBindIndependentlyStreamableEntityToPlayer(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	EntityId playerId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", playerId);
	m_pReplicationModel->RecvBindIndependentlyStreamableEntityToPlayer(entityId, playerId);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendUnbindIndependentlyStreamableEntityFromPlayer(
	const EntityId entityId,
	const EntityId playerId)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::UnbindIndependentlyStreamableEntityFromPlayer),
		true,
		16u,
		[entityId, playerId](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", playerId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgUnbindIndependentlyStreamableEntityFromPlayer(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	EntityId playerId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", playerId);
	m_pReplicationModel->RecvUnbindIndependentlyStreamableEntityFromPlayer(entityId, playerId);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble)
{
	if (GetLocalHostType() == EHostType::GameServer)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::StreamingBubbleCreate),
			true,
			0x3Eu,
			[&bubble](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<SActiveStreamingBubble>::VisitStruct(writer, bubble);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgStreamingBubbleCreate(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SActiveStreamingBubble bubble;
	SSerializedMetaData<SActiveStreamingBubble>::VisitStruct(reader, bubble);
	if (bubble.m_lifetime == EEntityUpdateBubbleLifetime::ConnectionLifetime)
	{
		m_ownedBubbleIds.emplace(bubble.m_uuid);
	}
	m_pReplicationModel->RecvBubbleCreate(bubble, weak_from_this());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendStreamingBubbleUpdate(const SActiveStreamingBubble& bubble)
{
	if (GetLocalHostType() == EHostType::GameServer)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::StreamingBubbleUpdate),
			true,
			0x3Eu,
			[&bubble](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<SActiveStreamingBubble>::VisitStruct(writer, bubble);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgStreamingBubbleUpdate(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SActiveStreamingBubble bubble;
	SSerializedMetaData<SActiveStreamingBubble>::VisitStruct(reader, bubble);
	if (m_ownedBubbleIds.find(bubble.m_uuid) == m_ownedBubbleIds.end())
	{
		return SDisconnectionInfo(
			30065,
			"%s(%u) sent from a remote host does not own this bubble - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	m_pReplicationModel->RecvBubbleUpdate(bubble);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendStreamingBubbleRemove(const CryGUID& bubbleId)
{
	if (GetLocalHostType() == EHostType::GameServer)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::StreamingBubbleRemove),
			true,
			16u,
			[&bubbleId](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "bubbleId", bubbleId);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgStreamingBubbleRemove(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CryGUID bubbleId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "bubbleId", bubbleId);
	if (m_ownedBubbleIds.find(bubbleId) == m_ownedBubbleIds.end())
	{
		return SDisconnectionInfo(
			30066,
			"%s(%u) sent from a remote host does not own this bubble - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	m_ownedBubbleIds.erase(bubbleId);
	m_pReplicationModel->RecvBubbleRemove(bubbleId);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendUpdateBubbleCreate(const SActiveStreamingBubble& bubble)
{
	if (GetLocalHostType() == EHostType::Replicant)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::UpdateBubbleCreate),
			true,
			0x3Eu,
			[&bubble](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<SActiveStreamingBubble>::VisitStruct(writer, bubble);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgUpdateBubbleCreate(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SActiveStreamingBubble bubble;
	SSerializedMetaData<SActiveStreamingBubble>::VisitStruct(reader, bubble);
	m_ownedBubbleIds.emplace(bubble.m_uuid);
	m_pReplicationModel->RecvBubbleCreate(bubble, weak_from_this());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendUpdateBubbleRemove(const CryGUID& bubbleId)
{
	if (GetLocalHostType() == EHostType::Replicant)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::UpdateBubbleRemove),
			true,
			16u,
			[&bubbleId](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "bubbleId", bubbleId);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}


CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgUpdateBubbleRemove(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CryGUID bubbleId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "bubbleId", bubbleId);
	if (m_ownedBubbleIds.find(bubbleId) == m_ownedBubbleIds.end())
	{
		return SDisconnectionInfo(
			30067,
			"%s(%u) sent from a remote host does not own this bubble - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	const size_t erased = m_ownedBubbleIds.erase(bubbleId);
	CRY_ASSERT(erased != 0);
	m_pReplicationModel->RecvBubbleRemove(bubbleId);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendPlayerInstanceId(
	const EntityId playerId,
	const EPlayerInstanceSlot slot,
	const EntityId instanceId)
{
	if (GetLocalHostType() == EHostType::GameServer)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::PlayerInstanceId),
			true,
			16u,
			[playerId, slot, instanceId](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<EntityId>::AcceptVisitor(writer, "playerId", playerId);
				uint8_t slotByte = static_cast<uint8_t>(slot);
				writer.GetStream().WriteAligned(&slotByte, sizeof(slotByte));
				SSerializedMetaData<EntityId>::AcceptVisitor(writer, "instanceId", instanceId);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgPlayerInstanceId(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"Only game servers should send %s(%u)",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId);
	}

	EntityId playerId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "playerId", playerId);
	uint8_t slotByte = 0;
	reader.GetStream().ReadAligned(&slotByte, sizeof(slotByte));
	EntityId instanceId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "instanceId", instanceId);

	m_pReplicationModel->RecvPlayerInstanceId(playerId, static_cast<EPlayerInstanceSlot>(slotByte), instanceId);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendEntityLayoutMismatch(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (GetLocalHostType() == EHostType::Replicant)
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent by Clients or Servers",
			"EntityLayoutMismatch",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutMismatch));
		return;
	}

	if (!pRepEnt.IsValid())
	{
		return;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt.Get()->GetEntityId());
	if (!pRepEntView.IsValid())
	{
		return;
	}

	if (!pRepEnt.Get()->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent when the final layout is known",
			"EntityLayoutMismatch",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutMismatch));
		return;
	}

	const SNetEntitySignature& signature = pRepEnt.Get()->GetSignature();
	const uint32_t layoutHash =
		(m_connectionInfo.m_remoteHostType == EHostType::GameClient)
			? signature.m_clientLayoutHash
			: signature.m_serverLayoutHash;

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityLayoutMismatch),
		true,
		12u,
		[pRepEnt, layoutHash](CSerializedStreamWriter& writer)
		{
			const EntityId entityId = pRepEnt.Get()->GetEntityId();
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			writer.GetStream().WriteAlignedUInt32(layoutHash);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntityLayoutMismatch(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (GetLocalHostType() != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30054,
			"Only replicants should receive %s(%u) - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);
	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid())
	{
		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView.Get()->GetReplicatedEntity();
		if (pRepEnt.Get()->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
		{
			uint32_t remoteHash = 0;
			reader.GetStream().ReadAlignedUInt32(remoteHash);
			const SNetEntitySignature& signature = pRepEnt.Get()->GetSignature();
			const uint32_t localHash =
				(m_connectionInfo.m_remoteHostType == EHostType::GameClient)
					? signature.m_clientLayoutHash
					: signature.m_serverLayoutHash;
			if (localHash != remoteHash)
			{
				SendEntityLayoutCompareAndDisconnect(pRepEnt);
			}
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendEntityLayoutCompareAndDisconnect(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (GetLocalHostType() != EHostType::Replicant)
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent by Replicants",
			"EntityLayoutCompareAndDisconnect",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutCompareAndDisconnect));
		return;
	}

	if (!pRepEnt.IsValid())
	{
		return;
	}

	if (!pRepEnt.Get()->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent when the final layout is known",
			"EntityLayoutCompareAndDisconnect",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutCompareAndDisconnect));
		return;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt);
	if (!pRepEntView.IsValid())
	{
		return;
	}

	const CReplicatedEntity* pEntity = pRepEnt.Get();
	const SNetEntitySignature signature = pEntity->GetSignature();

	bool pushedTraceScope = false;
	const STraceId& activeTraceId = STraceScope::GetTraceId();
	bool hasTraceId = false;
	for (size_t i = 0; i < sizeof(activeTraceId.uTraceId); ++i)
	{
		if (activeTraceId.uTraceId[i] != 0)
		{
			hasTraceId = true;
			break;
		}
	}
	if (!hasTraceId)
	{
		STraceScope::Push();
		pushedTraceScope = true;
	}

	const CSerializedEntityLayout& layout = pEntity->GetLayout();
	const uint16_t variableCount = layout.GetVariableCount();
	const uint16_t tokenCount = layout.GetTokenCount();
	const uint16_t remoteMethodCount = layout.GetRemoteMethodCount(m_connectionInfo.m_remoteHostType);

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
		"Invalid Layout (Send)",
		"Sending $$($$) - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ variableCount=$$ tokenCount=$$ remoteMethodCount=$$ signature=$$:$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
		"EntityLayoutCompareAndDisconnect",
		static_cast<unsigned int>(ENetMsgType::EntityLayoutCompareAndDisconnect),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
		cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
		variableCount,
		tokenCount,
		remoteMethodCount,
		signature.m_clientLayoutHash,
		signature.m_serverLayoutHash,
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));

	const size_t approxSize = 184u + 16u * (variableCount + tokenCount) + 12u * remoteMethodCount;
	const bool isClient = (m_connectionInfo.m_remoteHostType == EHostType::GameClient);

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityLayoutCompareAndDisconnect),
		true,
		approxSize,
		[pEntity, &layout, isClient](CSerializedStreamWriter& writer)
		{
			const EntityId entityId = pEntity->GetEntityId();
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			SSerializedMetaData<STraceId>::VisitStruct(writer, STraceScope::GetTraceId());
			layout.WriteLayout(writer, isClient);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntityLayoutCompareAndDisconnect(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) received from host that is not a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	STraceId traceId;
	std::memset(&traceId, 0, sizeof(traceId));
	SSerializedMetaData<STraceId>::VisitStruct(reader, traceId);

	bool pushedTraceScope = false;
	for (size_t i = 0; i < sizeof(traceId.uTraceId); ++i)
	{
		if (traceId.uTraceId[i] != 0)
		{
			STraceScope::Push(traceId);
			pushedTraceScope = true;
			break;
		}
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid())
	{
		CSerializedEntityLayout remoteLayout;
		remoteLayout.ReadLayout(reader);

		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView.Get()->GetReplicatedEntity();
		const CReplicatedEntity* pEntity = pRepEnt.Get();
		if (pEntity->ValidateLayoutMismatch(remoteLayout))
		{
			const char* className = pEntity->GetClass()->m_name;
			if (pushedTraceScope)
			{
				STraceScope::Pop();
			}
			return SDisconnectionInfo(
				30031,
				"Invalid Change Layout - connection={%u, %u} entityId={%llu} className={%s}",
				m_connectionId.m_index,
				m_connectionId.m_salt,
				entityId.GetValue(),
				className);
		}

		const SNetEntitySignature& signature = pEntity->GetSignature();
		const CSerializedEntityLayout& localLayout = pEntity->GetLayout();
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"Invalid Layout Wasted Recv",
			"Received $$($$) but there was no mismatch - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ variableCount=$$ tokenCount=$$ remoteMethodCount=$$ signature=$$:$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
			localLayout.GetVariableCount(),
			localLayout.GetTokenCount(),
			localLayout.GetRemoteMethodCount(m_connectionInfo.m_remoteHostType),
			signature.m_clientLayoutHash,
			signature.m_serverLayoutHash,
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (GetLocalHostType() == EHostType::Replicant)
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should not be sent by Replicants",
			"EntityLayoutChange",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutChange));
		return;
	}

	if (!pRepEnt.IsValid())
	{
		return;
	}

	const CReplicatedEntity* pEntity = pRepEnt.Get();
	if (GetLocalHostType() == EHostType::GameClient && !pEntity->HasFlags(ENTITY_FLAG_SERVER_ONLY))
	{
		CRY_ASSERT_MESSAGE(
			false,
			"Clients should only send %s(%u) for entities that are independently streamable",
			"EntityLayoutChange",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutChange));
		return;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pEntity->GetEntityId());
	if (!pRepEntView.IsValid())
	{
		return;
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetBindState() == EBindState::Bound)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(2),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Change Layout Already Enabled",
			"Cannot send $$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntityLayoutChange"),
			static_cast<unsigned int>(ENetMsgType::EntityLayoutChange),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
	}

	if (!pEntity->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent when the final layout is known",
			"EntityLayoutChange",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutChange));
		return;
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Change Layout",
			"$$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntityLayoutChange"),
			static_cast<unsigned int>(ENetMsgType::EntityLayoutChange),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
	}

	const CSerializedEntityLayout& layout = pEntity->GetLayout();
	const bool isClient = (m_connectionInfo.m_remoteHostType == EHostType::GameClient);
	const size_t approxSize =
		8u + 16u * (layout.GetVariableCount() + layout.GetTokenCount()) +
		12u * layout.GetRemoteMethodCount(m_connectionInfo.m_remoteHostType);

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityLayoutChange),
		true,
		approxSize,
		[pEntity, &layout, isClient](CSerializedStreamWriter& writer)
		{
			const EntityId entityId = pEntity->GetEntityId();
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			layout.WriteLayout(writer, isClient);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntityLayoutChange(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (GetLocalHostType() != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30054,
			"Only replicants should receive %s(%u)",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId);
	}

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (!pRepEntView.IsValid())
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"Recv Change Layout Missing Entity",
			"Ignoring $$($$) for missing entity - entityId=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (m_connectionInfo.m_remoteHostType == EHostType::GameClient && !pView->IsIndependentlyBound())
	{
		return SDisconnectionInfo(
			30068,
			"Clients should only send %s(%u) for entities that are independently bound",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId);
	}

	CSerializedEntityLayout layout;
	layout.ReadLayout(reader);
	const SNetEntitySignature signature(layout);
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
	const ERecvLayoutChangeResult recvResult = m_pReplicationModel->RecvEntityLayoutChange(this, pRepEnt, signature, layout);
	if (recvResult == ERecvLayoutChangeResult::ErrorLayoutLocked)
	{
		SendEntityLayoutCompareAndDisconnect(pRepEnt);
	}
	else if (recvResult == ERecvLayoutChangeResult::OkUpdated)
	{
		if (pView->GetBindState() == EBindState::Bound)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
				"Recv Change Layout Already Enabled",
				"$$($$) for $$ entity - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
				msgTypeId,
				cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
				cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
				pRepEnt.IsValid() ? pRepEnt.Get()->GetClassCRC() : 0u,
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendEntityLayoutConfirmed(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (GetLocalHostType() == EHostType::Replicant)
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent by Clients or Servers",
			"EntityLayoutConfirmed",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutConfirmed));
		return;
	}

	if (!pRepEnt.IsValid())
	{
		return;
	}

	const CReplicatedEntity* pEntity = pRepEnt.Get();
	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pEntity->GetEntityId());
	if (!pRepEntView.IsValid())
	{
		return;
	}

	if (!pEntity->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent when the final layout is known",
			"EntityLayoutConfirmed",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutConfirmed));
		return;
	}

	const SNetEntitySignature& signature = pEntity->GetSignature();
	const uint32_t layoutHash =
		(m_connectionInfo.m_remoteHostType == EHostType::GameClient)
			? signature.m_clientLayoutHash
			: signature.m_serverLayoutHash;

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetBindState() == EBindState::Bound)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Layout Confirmed Already Enabled",
			"Cannot send $$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntityLayoutConfirmed"),
			static_cast<unsigned int>(ENetMsgType::EntityLayoutConfirmed),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Layout Confirmed",
			"$$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, hash=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntityLayoutConfirmed"),
			static_cast<unsigned int>(ENetMsgType::EntityLayoutConfirmed),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u,
			layoutHash);
	}

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityLayoutConfirmed),
		true,
		12u,
		[pRepEnt, layoutHash](CSerializedStreamWriter& writer)
		{
			const EntityId entityId = pRepEnt.Get()->GetEntityId();
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			writer.GetStream().WriteAlignedUInt32(layoutHash);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntityLayoutConfirmed(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (GetLocalHostType() != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30054,
			"Only replicants should receive %s(%u) - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid())
	{
		uint32_t remoteHash = 0;
		reader.GetStream().ReadAlignedUInt32(remoteHash);

		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView.Get()->GetReplicatedEntity();
		if (pRepEnt.Get()->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
		{
			const SNetEntitySignature& signature = pRepEnt.Get()->GetSignature();
			const uint32_t localHash =
				(m_connectionInfo.m_remoteHostType == EHostType::GameClient)
					? signature.m_clientLayoutHash
					: signature.m_serverLayoutHash;
			if (localHash != remoteHash)
			{
				SendEntityLayoutCompareAndDisconnect(pRepEnt);
			}
		}
		else
		{
			m_pReplicationModel->RecvEntityLayoutConfirmed(this, pRepEnt, remoteHash);
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendEntityLayoutFinal(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	if (GetLocalHostType() != EHostType::Replicant)
	{
		return;
	}

	if (!pRepEnt.IsValid())
	{
		return;
	}

	const CReplicatedEntity* pEntity = pRepEnt.Get();
	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pEntity->GetEntityId());
	if (!pRepEntView.IsValid())
	{
		return;
	}

	if (!pEntity->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		CRY_ASSERT_MESSAGE(
			false,
			"%s(%u) should only be sent when the final layout is known",
			"EntityLayoutFinal",
			static_cast<unsigned int>(ENetMsgType::EntityLayoutFinal));
		return;
	}

	const SNetEntitySignature& signature = pEntity->GetSignature();
	const uint32_t layoutHash =
		(m_connectionInfo.m_remoteHostType == EHostType::GameClient)
			? signature.m_clientLayoutHash
			: signature.m_serverLayoutHash;

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetBindState() == EBindState::Bound)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Layout Hash Already Enabled",
			"Cannot send $$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntityLayoutFinal"),
			static_cast<unsigned int>(ENetMsgType::EntityLayoutFinal),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Layout Hash",
			"$$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, hash=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntityLayoutFinal"),
			static_cast<unsigned int>(ENetMsgType::EntityLayoutFinal),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u,
			layoutHash);
	}

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityLayoutFinal),
		true,
		12u,
		[pRepEnt, layoutHash](CSerializedStreamWriter& writer)
		{
			const EntityId entityId = pRepEnt.Get()->GetEntityId();
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			writer.GetStream().WriteAlignedUInt32(layoutHash);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntityLayoutFinal(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) received from host that is not a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (!pRepEntView.IsValid())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"Recv Layout Hash Missing Entity",
			"Ignoring $$($$) for missing entity - entityId=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
	if (pView->GetBindState() == EBindState::Bound)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"Recv Layout Hash Entity Already Enabled",
			"Ignoring $$($$) for $$ entity - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pRepEnt.IsValid() ? pRepEnt.Get()->GetClassCRC() : 0u,
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	uint32_t remoteHash = 0;
	reader.GetStream().ReadAlignedUInt32(remoteHash);
	if (!m_pReplicationModel->RecvEntityLayoutFinal(this, pRepEnt, remoteHash))
	{
		SendEntityLayoutMismatch(pRepEnt);
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::MarkEntityDirty(CigPODWeakPtr<CReplicatedEntityView> pRepEntView)
{
	CReplicatedEntityView* pView = pRepEntView.Get();
	if (!pView->IsDirty() && pView->GetBindState() == EBindState::Bound)
	{
		pView->MarkDirty();
		m_dirtyList.PushBack(pRepEntView);
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntitySnapshotUpdate(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 1u);

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "EntityID", entityId);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 2u);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid() && pRepEntView.Get()->GetBindState() == EBindState::Bound)
	{
		m_pReplicationModel->RecvEntitySnapshotUpdate(this, pRepEntView.Get()->GetReplicatedEntity(), reader, false);
	}
	else
	{
		const char* stateName = pRepEntView.IsValid() ? GetBindStateName(pRepEntView.Get()->GetBindState()) : "MISSING";
		CRY_ASSERT_MESSAGE(
			GetLocalHostType() == EHostType::Replicant,
			"Rejecting %s(%u) for %s entity - connection={%u, %u}, entityId=%llu",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			stateName,
			m_connectionId.m_index,
			m_connectionId.m_salt,
			entityId.GetValue());
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::SendPostSpawnSnapshotFlush(
	CigPODWeakPtr<CReplicatedEntityView> pRepEntView)
{
	if (GetLocalHostType() == EHostType::GameClient)
	{
		CRY_ASSERT_MESSAGE(false, "Cannot send EntitySnapshotFlush from a Client");
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	if (!pRepEntView.IsValid())
	{
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
	const CReplicatedEntity* pEntity = pRepEnt.Get();
	if (pEntity->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		DoEntitySnapshotFlush(pRepEntView);
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const SNetEntitySignature& signature = pEntity->GetSignature();
	const char* streamType = pView->IsIndependentlyBound() ? "Independent" : (pEntity->HasFlags(ENTITY_FLAG_UNSTREAMABLE) ? "Unstreamable" : "Streamable");
	const CryFixedStringT<37> nodeGuidStr = GetRemoteNetworkNodeId().m_val.Destruct();

	return SDisconnectionInfo(
		30069,
		"Cannot send %s(%u) for the post spawn snapshot until layout has been finalized -  entityId=%llu entityClass=\"%s\" streamType=\"%s\" state=%s clientHash=%u serverHash=%u  ViewName=\"%s\" connection={%u, %u} node_id=\"%s\" playerGEID=%llu",
		"EntitySnapshotFlush",
		static_cast<unsigned int>(ENetMsgType::EntitySnapshotFlush),
		pView->GetEntityId().GetValue(),
		pView->GetEntityClassName(),
		streamType,
		GetBindStateName(pView->GetBindState()),
		signature.m_clientLayoutHash,
		signature.m_serverLayoutHash,
		m_name.c_str(),
		m_connectionId.m_index,
		m_connectionId.m_salt,
		nodeGuidStr.c_str(),
		m_connectionInfo.m_playerGEID.GetValue());
}

void CReplicationViewNetworked::SendEntitySnapshotFlush(CigPODWeakPtr<CReplicatedEntityView> pRepEntView)
{
	if (GetLocalHostType() == EHostType::GameClient)
	{
		CRY_ASSERT_MESSAGE(false, "Cannot send EntitySnapshotFlush from a Client");
		return;
	}

	if (!pRepEntView.IsValid())
	{
		return;
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
	const CReplicatedEntity* pEntity = pRepEnt.Get();
	if (pEntity->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
	{
		DoEntitySnapshotFlush(pRepEntView);
		return;
	}

	const SNetEntitySignature& signature = pEntity->GetSignature();
	cigTrace(
		static_cast<ESeverity>(2),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
		"Send Snapshot Entity Layout Not Finalized",
		"Cannot send $$($$) for $$ entity until layout has been finalized - serverLayout=$$ clientLayout=$$ serverFinal=$$ clientFinal=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
		cigTraceFld_text<cigTraceFldDef_Name>("EntitySnapshotFlush"),
		static_cast<unsigned int>(ENetMsgType::EntitySnapshotFlush),
		cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(signature.m_serverLayoutHash),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(signature.m_clientLayoutHash),
		pEntity->IsLayoutFinalForHost(EHostType::GameServer),
		pEntity->IsLayoutFinalForHost(EHostType::GameClient),
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
		cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
		pEntity->GetClassCRC());
}

void CReplicationViewNetworked::DoEntitySnapshotFlush(CigPODWeakPtr<CReplicatedEntityView> pRepEntView)
{
	CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetActiveProps() == 0)
	{
		CRY_ASSERT(!pView->GetActiveVariables().AnyBitsSet());
		return;
	}

	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
	const CReplicatedEntity* pEntity = pRepEnt.Get();

	SParentAndTransform parentAndTransform;
	parentAndTransform.m_transform = pEntity->GetTransform();
	parentAndTransform.m_parentId = pEntity->GetParentId();
	parentAndTransform.m_parentAttachId = pEntity->GetParentAttachId();

	if (pView->IsIndependentlyBound())
	{
		const CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pEntity->GetParent();
		const CigPODWeakPtr<CReplicatedEntityView> pParentView = pParentRepEnt.IsValid() ? GetReplicatedEntityView(pParentRepEnt) : CigPODWeakPtr<CReplicatedEntityView>();
		if (!pParentView.IsValid() || pParentView.Get()->GetBindState() != EBindState::Bound)
		{
			CreateOverriddenParentAndTransformForEntity(pRepEnt, parentAndTransform);
		}
	}

	QueueNetMsg(CEntitySnapshotFlushMsg(pRepEntView, &parentAndTransform, m_connectionInfo.m_remoteHostType));
	pView->FlushActiveChanges();

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"EntitySnapshotFlush Send",
			"Send $$($$) for $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("EntitySnapshotFlush"),
			static_cast<unsigned int>(ENetMsgType::EntitySnapshotFlush),
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
			pEntity->GetClassCRC());
	}
}


CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgEntitySnapshotFlush(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType == EHostType::GameClient)
	{
		return SDisconnectionInfo(
			30055,
			"%s(%u) sent from a client - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 8u);

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 9u);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (!pRepEntView.IsValid())
	{
		const ESeverity severity = (m_connectionInfo.m_remoteHostType == EHostType::GameServer)
			? static_cast<ESeverity>(6)
			: static_cast<ESeverity>(3);
		cigTrace(
			severity,
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"EntitySnapshotFlush Unknown Entity",
			"Ignoring $$($$) for unknown entityId=$$ - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"EntitySnapshotFlush Recv",
			"Receive $$($$) for entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pRepEnt.IsValid() ? pRepEnt.Get()->GetClassCRC() : 0u);
	}

	m_pReplicationModel->RecvEntitySnapshotUpdate(this, pRepEnt, reader, true);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendRemoteMethodCall(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	const SRemoteMethodCall& remoteCall)
{
	if (m_bDead || m_bLocal)
	{
		return;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pRepEnt.IsValid()
		? GetReplicatedEntityView(pRepEnt.Get()->GetEntityId())
		: CigPODWeakPtr<CReplicatedEntityView>();
	if (!pRepEntView.IsValid())
	{
		CRY_ASSERT_MESSAGE(
			pRepEntView.IsValid(),
			"Rejected remote method send on MISSING entity entityId=%llu view=\"%s\"",
			pRepEnt.Get()->GetEntityId().GetValue(),
			m_name.c_str());
		return;
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetBindState() != EBindState::Bound)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151), static_cast<ETraceTag>(186) },
			"Remote Method Drop Send",
			"Rejected remote method send on $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
		return;
	}

	CRY_ASSERT(pRepEnt->IsLayoutFinalForHost(GetRemoteHostType()));
	QueueNetMsg(CRemoteMethodCallMsg(pRepEntView, remoteCall));
}

void CReplicationViewNetworked::SendRemoteMethodCall(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	const SRemoteMethodCall& remoteCall,
	SNetworkNodeId fromNodeId)
{
	if (m_bDead || m_bLocal)
	{
		return;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pRepEnt.IsValid()
		? GetReplicatedEntityView(pRepEnt.Get()->GetEntityId())
		: CigPODWeakPtr<CReplicatedEntityView>();
	if (!pRepEntView.IsValid())
	{
		CRY_ASSERT_MESSAGE(
			pRepEntView.IsValid(),
			"Rejected remote method send on MISSING entity entityId=%llu view=\"%s\"",
			pRepEnt.Get()->GetEntityId().GetValue(),
			m_name.c_str());
		return;
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetBindState() != EBindState::Bound)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151), static_cast<ETraceTag>(186) },
			"Remote Method Drop Send (Relay)",
			"Rejected remote method send on $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
		return;
	}

	CRY_ASSERT(pRepEnt->IsLayoutFinalForHost(GetRemoteHostType()));
	if (gEnv->bIsService)
	{
		QueueNetMsg(CRemoteMethodCallFromMsg(pView->GetEntityId(), remoteCall, fromNodeId));
	}
	else
	{
		QueueNetMsg(CRemoteMethodCallMsg(pRepEntView, remoteCall));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgRemoteMethodCallFrom(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	SNetworkNodeId fromNodeId;
	SRemoteMethodCall remoteCall;
	remoteCall.m_pBuffer = CNetwork::Get()->AllocateSharedSerializedBuffer(0);
	remoteCall.m_methodId = static_cast<uint16_t>(-1);

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 6u);

	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_val", fromNodeId.m_val);
	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);
	SSerializedMetaData<SRemoteMethodCall>::VisitStruct(reader, remoteCall);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 7u);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid() && pRepEntView.Get()->GetBindState() == EBindState::Bound)
	{
		m_pReplicationModel->RecvRemoteMethodCall(
			this,
			fromNodeId,
			SNetworkNodeId::INVALID_NETWORK_NODE_ID,
			pRepEntView.Get()->GetReplicatedEntity(),
			remoteCall);
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const char* stateName = pRepEntView.IsValid() ? GetBindStateName(pRepEntView.Get()->GetBindState()) : "MISSING";
	CRY_ASSERT_MESSAGE(
		GetLocalHostType() == EHostType::Replicant,
		"Receive of remote method on entity that is %s",
		stateName);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgRemoteMethodCall(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	SRemoteMethodCall remoteCall;
	remoteCall.m_pBuffer = CNetwork::Get()->AllocateSharedSerializedBuffer(0);
	remoteCall.m_methodId = static_cast<uint16_t>(-1);

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 24u);

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);
	SSerializedMetaData<SRemoteMethodCall>::VisitStruct(reader, remoteCall);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 25u);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid() && pRepEntView.Get()->GetBindState() == EBindState::Bound)
	{
		m_pReplicationModel->RecvRemoteMethodCall(
			this,
			GetRemoteNetworkNodeId(),
			SNetworkNodeId::INVALID_NETWORK_NODE_ID,
			pRepEntView.Get()->GetReplicatedEntity(),
			remoteCall);
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const char* stateName = pRepEntView.IsValid() ? GetBindStateName(pRepEntView.Get()->GetBindState()) : "MISSING";
	CRY_ASSERT_MESSAGE(
		GetLocalHostType() == EHostType::Replicant,
		"Receive of remote method on entity that is %s",
		stateName);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendRemoteMethodCallResponse(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	const SRemoteMethodCall& remoteCall,
	SNetworkNodeId toNodeId)
{
	if (m_bDead || m_bLocal)
	{
		return;
	}

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pRepEnt.IsValid()
		? GetReplicatedEntityView(pRepEnt.Get()->GetEntityId())
		: CigPODWeakPtr<CReplicatedEntityView>();
	if (!pRepEntView.IsValid())
	{
		CRY_ASSERT_MESSAGE(
			pRepEntView.IsValid(),
			"Rejected remote method send on MISSING entity entityId=%llu view=\"%s\"",
			pRepEnt.Get()->GetEntityId().GetValue(),
			m_name.c_str());
		return;
	}

	const CReplicatedEntityView* pView = pRepEntView.Get();
	if (pView->GetBindState() != EBindState::Bound)
	{
		const CigPODWeakPtr<const CReplicatedEntity> pViewRepEnt = pView->GetReplicatedEntity();
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151), static_cast<ETraceTag>(186) },
			"Remote Method Drop Send (Response)",
			"Rejected remote method send on $$ entity - ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_State>(GetBindStateName(pView->GetBindState())),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
			pViewRepEnt.IsValid() ? pViewRepEnt.Get()->GetClassCRC() : 0u);
		return;
	}

	CRY_ASSERT(pRepEnt->IsLayoutFinalForHost(GetRemoteHostType()));
	QueueNetMsg(CRemoteMethodResponseMsg(pView->GetEntityId(), toNodeId, remoteCall));
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgRemoteMethodCallResponse(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	SNetworkNodeId toNodeId;
	SRemoteMethodCall remoteCall;
	remoteCall.m_pBuffer = CNetwork::Get()->AllocateSharedSerializedBuffer(0);
	remoteCall.m_methodId = static_cast<uint16_t>(-1);

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 22u);

	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_val", toNodeId.m_val);
	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);
	SSerializedMetaData<SRemoteMethodCall>::VisitStruct(reader, remoteCall);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 23u);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid() && pRepEntView.Get()->GetBindState() == EBindState::Bound)
	{
		m_pReplicationModel->RecvRemoteMethodCall(
			this,
			SNetworkNodeId::INVALID_NETWORK_NODE_ID,
			toNodeId,
			pRepEntView.Get()->GetReplicatedEntity(),
			remoteCall);
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const char* stateName = pRepEntView.IsValid() ? GetBindStateName(pRepEntView.Get()->GetBindState()) : "MISSING";
	CRY_ASSERT_MESSAGE(
		GetLocalHostType() == EHostType::Replicant,
		"Receive of remote method on entity that is %s",
		stateName);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendTokenRequest(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	const STokenRequestParams& requestParams)
{
	CRY_ASSERT(pRepEnt->IsLayoutFinalForHost(GetRemoteHostType()));
	const EntityId entityId = pRepEnt.Get()->GetEntityId();
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityTokenRequest),
		true,
		13u,
		[entityId, &requestParams](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			SSerializedMetaData<STokenRequestParams>::VisitStruct(writer, requestParams);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgTokenRequest(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (!pRepEntView.IsValid())
	{
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	STokenRequestParams requestParams;
	SSerializedMetaData<STokenRequestParams>::VisitStruct(reader, requestParams);

	CReplicatedEntityView* pView = pRepEntView.Get();
	const CigResult<SRequestTokenSuccess, ERequestTokenFailure> tokenResult =
		m_pReplicationModel->RecvTokenRequest(this, pView->GetReplicatedEntity(), requestParams);
	if (tokenResult)
	{
		if (pView->GetHeldTokenCount() == 0)
		{
			m_repEntViewsHoldingTokens.emplace(pRepEntView);
		}
		pView->IncrementHeldTokenCount();
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	if (static_cast<int>(tokenResult.GetError()) == 2)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
			"Unauthorized Token Request (Server-Only)",
			"Client requested server-only token ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ entityId=$$ tokenId=$$",
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(entityId.GetValue(), "entityId"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(requestParams.m_tokenId, "tokenId"));

		return SDisconnectionInfo(
			30071,
			"Client requested a server-only token, indicator of a hacked client entityId=%llu",
			"tokenId=%u");
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendTokenRelease(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	uint16_t tokenId)
{
	CRY_ASSERT(pRepEnt->IsLayoutFinalForHost(GetRemoteHostType()));
	const EntityId entityId = pRepEnt.Get()->GetEntityId();
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityTokenRelease),
		true,
		9u,
		[entityId, tokenId](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			writer.GetStream().WriteVarInt(static_cast<uint32_t>(tokenId));
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgTokenRelease(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (pRepEntView.IsValid())
	{
		uint32_t tokenId = 0;
		reader.GetStream().ReadVarInt(tokenId);
		CReplicatedEntityView* pView = pRepEntView.Get();
		m_pReplicationModel->RecvTokenRelease(this, pView->GetReplicatedEntity(), static_cast<uint16_t>(tokenId));
		pView->DecrementHeldTokenCount();
		if (pView->GetHeldTokenCount() == 0)
		{
			m_repEntViewsHoldingTokens.erase(pRepEntView);
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendTokenEvent(
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	const STokenEventParams& eventParams)
{
	CRY_ASSERT(pRepEnt->IsLayoutFinalForHost(GetRemoteHostType()));
	const EntityId entityId = pRepEnt.Get()->GetEntityId();
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::EntityTokenEvent),
		true,
		11u,
		[entityId, &eventParams](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", entityId);
			SSerializedMetaData<STokenEventParams>::VisitStruct(writer, eventParams);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgTokenEvent(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
	if (!pRepEntView.IsValid())
	{
		CRY_ASSERT_MESSAGE(
			false,
			"Rejected token event send on MISSING entity entityId=%llu view=\"%s\"",
			entityId.GetValue(),
			m_name.c_str());
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	STokenEventParams eventParams;
	SSerializedMetaData<STokenEventParams>::VisitStruct(reader, eventParams);
	m_pReplicationModel->RecvTokenEvent(this, pRepEntView.Get()->GetReplicatedEntity(), eventParams);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}


void CReplicationViewNetworked::SendBindBatchBegin(unsigned int batchId)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BindBatchBegin),
		true,
		4u,
		[batchId](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteAlignedUInt32(batchId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Bind Batch Begin",
			"$$($$) - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>("BindBatchBegin"),
			static_cast<unsigned int>(ENetMsgType::BindBatchBegin),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBindBatchBegin(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	uint32_t batchId = 0;
	reader.GetStream().ReadAlignedUInt32(batchId);

	if (m_receivingBindBatches.m_waitAsyncSpawns.find(batchId) != m_receivingBindBatches.m_waitAsyncSpawns.end() ||
		m_receivingBindBatches.m_deferPostSpawnSnapshot.find(batchId) != m_receivingBindBatches.m_deferPostSpawnSnapshot.end())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindBeginWrongState",
			"Ignoring $$($$) for batch already in another state - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const std::shared_ptr<SBindBatchData> pBatchData = std::make_shared<SBindBatchData>(batchId);
	const std::pair<std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator, bool> insertResult =
		m_receivingBindBatches.m_receiving.try_emplace(batchId, pBatchData);
	if (insertResult.second)
	{
		if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
				"BindBegin",
				"$$($$) for batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
				msgTypeId,
				cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		}
		m_pReplicationModel->RecvBindBatchBegin(batchId, m_connectionId);
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindDuplicateBatchId",
			"Ignoring duplicate $$($$) for batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendBindBatchAddBind(
	unsigned int batchId,
	CigPODWeakPtr<CReplicatedEntityView> pRepEntView,
	const SParentAndTransform& parentAndTransform)
{
	const EHostType toHostType = m_connectionInfo.m_remoteHostType;
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView.Get()->GetReplicatedEntity();
	const CReplicatedEntity* pEntity = pRepEnt.Get();
	const size_t approxSize = pEntity->GetEstimatedBindBytes(toHostType) + 12u;

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BindBatchAddBind),
		true,
		approxSize,
		[batchId, toHostType, &parentAndTransform, pRepEnt](CSerializedStreamWriter& writer)
		{
			CBitStream& stream = writer.GetStream();
			stream.WriteAlignedUInt32(8u);
			const EntityId entityId = pRepEnt.Get()->GetEntityId();
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "entityId", entityId);
			stream.WriteAlignedUInt32(batchId);
			stream.WriteAlignedUInt32(9u);
			pRepEnt.Get()->WriteBind(toHostType, parentAndTransform, writer);
			stream.WriteAlignedUInt32(10u);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());

	if (pEntity->HasFlags(ENTITY_FLAG_PLAYER))
	{
		if (toHostType == EHostType::GameServer || m_connectionInfo.m_playerGEID == pEntity->GetEntityId())
		{
			const CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pEntity->GetParent();
			const EntityId parentEntityId = pParentRepEnt.IsValid() ? pParentRepEnt.Get()->GetEntityId() : pEntity->GetParentId();
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
				"Send Bind Batch Add Player",
				"Bind Batch Add sent for player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
				cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetParentAttachId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetFlags(), "Flags"),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
		}
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		const SReplicatedEntityLookupId lookupId = pRepEnt.IsValid()
			? pEntity->GetLookupId()
			: SReplicatedEntityLookupId::INVALID_LOOKUPID;

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Bind Batch Add Bind",
			"$$($$) for entity - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>("BindBatchAddBind"),
			static_cast<unsigned int>(ENetMsgType::BindBatchAddBind),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEntView.Get()->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pEntity->GetClass()->m_name : "<No Replicated Entity>"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pEntity->GetClassCRC() : 0u));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBindBatchAddBind(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 8u);

	EntityId entityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", entityId);

	uint32_t batchId = 0;
	stream.ReadAlignedUInt32(batchId);

	uint32_t midMarker = 0;
	stream.ReadAlignedUInt32(midMarker);
	CRY_ASSERT(midMarker == 9u);

	if (entityId.GetValue() == 0)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135), static_cast<ETraceTag>(52) },
			"BindInvalidEntityId",
			"Invalid entity id in bind");
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	if (m_receivingBindBatches.m_waitAsyncSpawns.find(batchId) != m_receivingBindBatches.m_waitAsyncSpawns.end() ||
		m_receivingBindBatches.m_deferPostSpawnSnapshot.find(batchId) != m_receivingBindBatches.m_deferPostSpawnSnapshot.end())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindBatchWrongState",
			"Ignoring $$($$) for batch already in another state - batch=$$ entityId=$$ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator batchIt =
		m_receivingBindBatches.m_receiving.find(batchId);
	if (batchIt == m_receivingBindBatches.m_receiving.end())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindUnknownBatch",
			"Ignoring $$($$) for unknown batch - batch=$$ entityId=$$ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindAddEntity",
			"$$($$) add entity to bind batch - batch=$$ entityId=$$ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	const CigResult<CigPODWeakPtr<const CReplicatedEntity>, SDisconnectionInfo> bindResult =
		m_pReplicationModel->RecvBindBatchAddBind(this, entityId, batchId, reader);
	if (!bindResult)
	{
		return CigOptionalErrorResult<SDisconnectionInfo>(bindResult.GetError());
	}

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 10u);

	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = bindResult.GetSuccess();
	const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = CreateEntityView(pRepEnt);
	if (pRepEntView.IsValid())
	{
		batchIt->second->m_replicatedEntityViewList.push_back(pRepEntView);
	}

	const CReplicatedEntity* pEntity = pRepEnt.Get();
	if (pEntity->HasFlags(ENTITY_FLAG_PLAYER))
	{
		if (GetLocalHostType() == EHostType::GameServer || m_connectionInfo.m_playerGEID == pEntity->GetEntityId())
		{
			const CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pEntity->GetParent();
			const EntityId parentEntityId = pParentRepEnt.IsValid() ? pParentRepEnt.Get()->GetEntityId() : pEntity->GetParentId();
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
				"Recv Bind Batch Add Player",
				"Bind Batch Add received for player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
				cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetParentAttachId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetFlags(), "Flags"),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendBindBatchWaitingForAsyncSpawns(unsigned int batchId)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BindBatchWaitingForAsyncSpawns),
		true,
		4u,
		[batchId](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteAlignedUInt32(batchId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"Send Bind Batch Waiting For Async Spawns",
			"$$($$) - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>("BindBatchWaitingForAsyncSpawns"),
			static_cast<unsigned int>(ENetMsgType::BindBatchWaitingForAsyncSpawns),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBindBatchWaitingForAsyncSpawns(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	uint32_t batchId = 0;
	reader.GetStream().ReadAlignedUInt32(batchId);

	const std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator batchIt =
		m_receivingBindBatches.m_receiving.find(batchId);
	if (batchIt == m_receivingBindBatches.m_receiving.end())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"WaitAsyncSpawnsUnknownBatch",
			"Ignoring $$($$) for unknown batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	std::shared_ptr<SBindBatchData> pBatchData = std::move(batchIt->second);
	m_receivingBindBatches.m_receiving.erase(batchIt);
	pBatchData->m_state = EBindBatchState::WaitAsyncSpawns;

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"WaitAsyncSpawns",
			"$$($$) waiting for async spawns - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	const std::pair<std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator, bool> insertResult =
		m_receivingBindBatches.m_waitAsyncSpawns.try_emplace(batchId, pBatchData);
	CRY_ASSERT_MESSAGE(
		insertResult.second,
		"Bind batch id conflict - batch=%u, connection={%u, %u}",
		batchId,
		m_connectionId.m_index,
		m_connectionId.m_salt);

	m_pReplicationModel->RecvBindBatchWaitingForAsyncSpawns(batchId, m_connectionId);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

bool CReplicationViewNetworked::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return false;
	}

	if (CNetCVars::Get().net_debug_validate_async_spawns_completed != 0 &&
		GetLocalHostType() == EHostType::GameServer)
	{
		const std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::const_iterator waitIt =
			m_receivingBindBatches.m_waitAsyncSpawns.find(batchId);
		if (waitIt != m_receivingBindBatches.m_waitAsyncSpawns.end())
		{
			const std::shared_ptr<SBindBatchData> pBatchData = waitIt->second;
			for (const CigPODWeakPtr<CReplicatedEntityView>& pView : pBatchData->m_replicatedEntityViewList)
			{
				if (pView.IsValid())
				{
					const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView.Get()->GetReplicatedEntity();
					const CReplicatedEntity* pEntity = pRepEnt.Get();
					if (!pEntity->IsLayoutFinalForHost(m_connectionInfo.m_remoteHostType))
					{
						cigTrace(
							static_cast<ESeverity>(2),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151), static_cast<ETraceTag>(52) },
							"Async Spawns Validation (Failed)",
							"Validation of an attempt to send BindBatchAsyncSpawnsCompleted failed.entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
							cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()));
					}
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(7),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151), static_cast<ETraceTag>(52) },
						"Async Spawns Validation (Missing Entity)",
						"Replicated entity that is part of a completing spawn batch does not exist. This could mean that we never sent a ChangeLayout for this entity. BatchId[$$]",
						pBatchData->m_batchId);
				}
			}
		}
	}

	if (!CReplicationViewAsyncSpawns::BindBatchAsyncSpawnsCompleted(batchId))
	{
		return false;
	}

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BindBatchAsyncSpawnsCompleted),
		true,
		4u,
		[batchId](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteAlignedUInt32(batchId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"AsyncSpawnsCompletedSend",
			"$$($$) async spawns completed - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>("BindBatchAsyncSpawnsCompleted"),
			static_cast<unsigned int>(ENetMsgType::BindBatchAsyncSpawnsCompleted),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	return true;
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBindBatchAsyncSpawnsCompleted(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	uint32_t batchId = 0;
	reader.GetStream().ReadAlignedUInt32(batchId);

	const std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator batchIt =
		m_sendingBindBatches.m_waitAsyncSpawns.find(batchId);
	if (batchIt == m_sendingBindBatches.m_waitAsyncSpawns.end())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"AsyncSpawnsCompletedUnknownBatch",
			"Ignoring $$($$) for unknown batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	std::shared_ptr<SBindBatchData> pBatchData = std::move(batchIt->second);
	m_sendingBindBatches.m_waitAsyncSpawns.erase(batchIt);

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"AsyncSpawnsCompletedRecv",
			"$$($$) async spawns completed - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	if (m_connectionInfo.m_remoteHostType != EHostType::GameClient)
	{
		for (const CigPODWeakPtr<CReplicatedEntityView>& pView : pBatchData->m_replicatedEntityViewList)
		{
			if (pView.IsValid())
			{
				const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView.Get()->GetReplicatedEntity();
				const CReplicatedEntity* pEntity = pRepEnt.Get();
				if (!m_pReplicationModel->RecvBindBatchAsyncSpawnsVerifyLayout(m_connectionInfo.m_remoteHostType, pRepEnt))
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135), static_cast<ETraceTag>(52) },
						"Async Spawns Validate Layout (Failed)",
						"Invaliud layout for completing spawn for $$ - batch=$$, connection={$$, $$}, entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
						cigTraceFld_text<cigTraceFldDef_Text>(m_processName.c_str()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
						cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()));

					if (CNetCVars::Get().net_debug_validate_async_spawns_completed != 0)
					{
						return SDisconnectionInfo(
							30070,
							"%s(%u) failed to complete the spawns of %llu(%s) - layoutFinal{%b, %b} connection={%u, %u} batchId={%u}",
							s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
							msgTypeId,
							pEntity->GetEntityId().GetValue(),
							pEntity->GetClass()->m_name,
							pEntity->IsLayoutFinalForHost(EHostType::GameServer),
							pEntity->IsLayoutFinalForHost(EHostType::GameClient),
							m_connectionId.m_index,
							m_connectionId.m_salt,
							batchId);
					}
				}
			}
		}
	}

	pBatchData->m_numReplicatedEntitiesNotReady = static_cast<unsigned int>(pBatchData->m_replicatedEntityViewList.size());
	for (const CigPODWeakPtr<CReplicatedEntityView>& pView : pBatchData->m_replicatedEntityViewList)
	{
		if (pView.IsValid())
		{
			CReplicatedEntityView* pViewPtr = pView.Get();
			const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pViewPtr->GetReplicatedEntity();
			if (pRepEnt.Get()->HasFlags(ENTITY_FLAG_REPLICATION_ROOT) &&
				!pRepEnt.Get()->HasFlags(ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED))
			{
				m_pReplicationModel->RecvBindBatchAsyncSpawnsCompleted(shared_from_this(), pRepEnt);
			}

			if (!ShouldBlockBindBatch(pViewPtr))
			{
				pViewPtr->SetBlockedBindBatch(std::weak_ptr<SBindBatchData>());
				CRY_ASSERT(pBatchData->m_numReplicatedEntitiesNotReady > 0);
				--pBatchData->m_numReplicatedEntitiesNotReady;
			}

			if (pRepEnt.IsValid() && pRepEnt.Get()->HasFlags(ENTITY_FLAG_PLAYER))
			{
				const CReplicatedEntity* pEntity = pRepEnt.Get();
				if (m_connectionInfo.m_remoteHostType == EHostType::GameServer || m_connectionInfo.m_playerGEID == pEntity->GetEntityId())
				{
					const CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pEntity->GetParent();
					const EntityId parentEntityId = pParentRepEnt.IsValid() ? pParentRepEnt.Get()->GetEntityId() : pEntity->GetParentId();
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
						"Recv Async Spawns Completed Player",
						"Async Spawns Completed received for player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
						cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
						cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
						cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
						cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
						cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetParentAttachId()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetFlags(), "Flags"),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
				}
			}
		}
		else
		{
			CRY_ASSERT(pBatchData->m_numReplicatedEntitiesNotReady > 0);
			--pBatchData->m_numReplicatedEntitiesNotReady;
		}
	}

	if (pBatchData->m_numReplicatedEntitiesNotReady != 0)
	{
		pBatchData->m_state = EBindBatchState::WaitForReadyToEnable;
		const std::pair<std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator, bool> insertResult =
			m_sendingBindBatches.m_waitForReadyToEnable.try_emplace(batchId, pBatchData);
		CRY_ASSERT_MESSAGE(
			insertResult.second,
			"Bind batch id conflict - batch=%u, connection={%u, %u}",
			batchId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}
	else
	{
		pBatchData->m_state = EBindBatchState::SendPostSpawnSnapshot;
		m_sendingBindBatches.m_sendPostSpawnSnapshot.push_back(pBatchData);
		ScheduleWriteMessages();
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::SendPostSpawnSnapshots(
	const std::shared_ptr<SBindBatchData>& pBatchData)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!pBatchData)
	{
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	for (const CigPODWeakPtr<CReplicatedEntityView>& pView : pBatchData->m_replicatedEntityViewList)
	{
		const CigOptionalErrorResult<SDisconnectionInfo> flushResult = SendPostSpawnSnapshotFlush(pView);
		if (!flushResult)
		{
			return flushResult;
		}
		CRY_ASSERT(!pView.IsValid() || !pView.Get()->GetActiveProps());
	}

	const CigOptionalErrorResult<SDisconnectionInfo> baseResult = CReplicationViewAsyncSpawns::SendPostSpawnSnapshots(pBatchData);
	if (!baseResult)
	{
		return baseResult;
	}

	const unsigned int batchId = pBatchData->m_batchId;
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BindBatchEnd),
		true,
		4u,
		[batchId](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteAlignedUInt32(batchId);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
			"BindBatchEnd Send",
			"$$($$) send post spawn snapshot - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>("BindBatchEnd"),
			static_cast<unsigned int>(ENetMsgType::BindBatchEnd),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	if (m_connectionInfo.m_remoteHostType != EHostType::GameClient)
	{
		for (const CigPODWeakPtr<CReplicatedEntityView>& pView : pBatchData->m_replicatedEntityViewList)
		{
			if (pView.IsValid())
			{
				const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView.Get()->GetReplicatedEntity();
				if (pRepEnt.Get()->HasFlags(ENTITY_FLAG_REPLICATION_ROOT) &&
					!pRepEnt.Get()->HasFlags(ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED))
				{
					m_pReplicationModel->AssignAuthorityPostBind(shared_from_this(), pRepEnt);
				}
			}
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBindBatchEnd(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	uint32_t batchId = 0;
	reader.GetStream().ReadAlignedUInt32(batchId);

	const std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator batchIt =
		m_receivingBindBatches.m_deferPostSpawnSnapshot.find(batchId);
	if (batchIt != m_receivingBindBatches.m_deferPostSpawnSnapshot.end())
	{
		const std::shared_ptr<SBindBatchData> pBatchData = std::move(batchIt->second);
		m_receivingBindBatches.m_deferPostSpawnSnapshot.erase(batchIt);

		if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
				"BindEndRecv",
				"Received $$($$) for batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
				msgTypeId,
				cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		}

		m_pReplicationModel->RecvBindBatchEnd(batchId, m_connectionId);

		for (const CigPODWeakPtr<CReplicatedEntityView>& pView : pBatchData->m_replicatedEntityViewList)
		{
			if (pView.IsValid())
			{
				CReplicatedEntityView* pViewPtr = pView.Get();
				if (pViewPtr->GetBindState() == EBindState::Binding)
				{
					pViewPtr->SetBindState(EBindState::Bound);
				}
				if (pViewPtr->GetActiveProps() != 0)
				{
					MarkEntityDirty(pView);
				}

				const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pViewPtr->GetReplicatedEntity();
				const CReplicatedEntity* pEntity = pRepEnt.Get();
				if (GetLocalHostType() == EHostType::GameServer || m_connectionInfo.m_playerGEID == pViewPtr->GetEntityId())
				{
					if (pEntity->HasFlags(ENTITY_FLAG_PLAYER))
					{
						const CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pEntity->GetParent();
						const EntityId parentEntityId = pParentRepEnt.IsValid() ? pParentRepEnt.Get()->GetEntityId() : pEntity->GetParentId();
						cigTrace(
							static_cast<ESeverity>(5),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
							"Recv Bind Batch End Player",
							"Bind Batch End enabled player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
							cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
							cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
							cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
							cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
							cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetParentAttachId()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetFlags(), "Flags"),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
					}
				}
			}
		}

		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	if (m_receivingBindBatches.m_receiving.erase(batchId) != 0)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindEndTooEarly",
			"Received $$($$) for batch still being transmitted - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}
	else if (m_receivingBindBatches.m_waitAsyncSpawns.erase(batchId) != 0)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindEndStillSpawning",
			"Received $$($$) for batch still being spawned - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"BindEndUnknownBatch",
			"Received $$($$) for unknown batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(batchId, "batchId"),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}


CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgUnbindBatch(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SMsgUnbindBatch msg;
	SSerializedMetaData<SMsgUnbindBatch>::VisitStruct(reader, msg);

	std::unordered_map<unsigned int, SUnbindBatch>::iterator batchIt = m_receivingUnbindBatches.end();
	if (msgTypeId == static_cast<unsigned int>(ENetMsgType::UnbindBatch) ||
		msgTypeId == static_cast<unsigned int>(ENetMsgType::UnbindBatchBegin))
	{
		const std::pair<std::unordered_map<unsigned int, SUnbindBatch>::iterator, bool> insertResult =
			m_receivingUnbindBatches.try_emplace(msg.m_batchId);
		CRY_ASSERT_MESSAGE(
			insertResult.second,
			"%s(%u) for duplicate batch=%u",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			msg.m_batchId);

		batchIt = insertResult.first;
		const size_t reserveCount = 4u * msg.m_entities.size();
		batchIt->second.m_entityViewsToUnbind.reserve(reserveCount);
		batchIt->second.m_modelEntitiesToUnbind.reserve(reserveCount);
	}
	else if (
		msgTypeId == static_cast<unsigned int>(ENetMsgType::UnbindBatchAddUnbind) ||
		msgTypeId == static_cast<unsigned int>(ENetMsgType::UnbindBatchEnd))
	{
		batchIt = m_receivingUnbindBatches.find(msg.m_batchId);
	}
	else
	{
		CryFatalError(
			"Message type %s(%u) is missing from switch statement",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId);
	}

	if (batchIt == m_receivingUnbindBatches.end())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"UnbindRecvUnknownBatch",
			"$$($$) for unknown batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(msg.m_batchId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch != 0)
	{
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
			"UnbindRecv",
			"$$($$) for batch - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(msg.m_batchId),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
			cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
	}

	SUnbindBatch& batch = batchIt->second;
	for (const EntityId entityId : msg.m_entities)
	{
		const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
		if (!pRepEntView.IsValid())
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
				"UnbindRecvUnknownEntity",
				"$$($$) for unknown entity - batch=$$ entityId=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
				msgTypeId,
				cigTraceFld_ulong<cigTraceFldDef_UInt>(msg.m_batchId),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
			continue;
		}

		const CReplicatedEntityView* pView = pRepEntView.Get();
		const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pView->GetReplicatedEntity();
		if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
		{
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(135) },
				"UnbindRecvEntity",
				"$$($$) for entity - batch=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\" entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
				msgTypeId,
				cigTraceFld_ulong<cigTraceFldDef_UInt>(msg.m_batchId),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pView->GetEntityId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetIndex() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt.Get()->GetLookupId().GetSalt() : SReplicatedEntityLookupId::INVALID_LOOKUPID.GetSalt()),
				cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt.Get()->GetClass()->m_name : "<No Replicated Entity>"),
				pRepEnt.IsValid() ? pRepEnt.Get()->GetClassCRC() : 0u);
		}

		const CReplicatedEntity* pEntity = pRepEnt.Get();
		if ((pEntity->HasFlags(ENTITY_FLAG_PLAYER) && GetLocalHostType() == EHostType::GameClient) ||
			m_connectionInfo.m_playerGEID == pEntity->GetEntityId())
		{
			const CigPODWeakPtr<const CReplicatedEntity> pParent = pEntity->GetParent();
			const EntityId parentEntityId = pParent.IsValid() ? pParent.Get()->GetEntityId() : pEntity->GetParentId();
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
				"Recv Unbind Batch Add Player",
				"Unbind Batch Add sent for player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
				cigTraceFld_ulong<cigTraceFldDef_UInt>(msg.m_batchId),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
				cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetParentAttachId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetFlags(), "Flags"),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
		}

		pEntity->ForEachUntil<&CReplicatedEntity::IsReplicationRoot>(
			[this, &batch](const CigPODWeakPtr<const CReplicatedEntity>& pChildRepEnt) -> bool
			{
				const CigPODWeakPtr<CReplicatedEntityView> pChildView = GetReplicatedEntityView(pChildRepEnt.Get()->GetEntityId());
				if (pChildView.IsValid())
				{
					batch.m_entityViewsToUnbind.push_back(pChildView);
				}

				if ((pChildRepEnt.Get()->GetFlags() & (ENTITY_FLAG_REPLICATION_ROOT | ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED)) == ENTITY_FLAG_REPLICATION_ROOT)
				{
					batch.m_modelEntitiesToUnbind.push_back(pChildRepEnt);
				}

				return true;
			});
	}

	if (msgTypeId == static_cast<unsigned int>(ENetMsgType::UnbindBatch) ||
		msgTypeId == static_cast<unsigned int>(ENetMsgType::UnbindBatchEnd))
	{
		for (const CigPODWeakPtr<CReplicatedEntityView>& pViewToDestroy : batch.m_entityViewsToUnbind)
		{
			DestroyEntityView(pViewToDestroy);
		}

		m_pReplicationModel->RecvUnbindBatch(
			msg.m_batchId,
			m_connectionId,
			eastl::span<const CigPODWeakPtr<const CReplicatedEntity>>(
				batch.m_modelEntitiesToUnbind.data(),
				batch.m_modelEntitiesToUnbind.size()));

		m_receivingUnbindBatches.erase(batchIt);
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendChangeAuthority(
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& replicatedEntities,
	bool bHasAuthority)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return;
	}

	CRY_ASSERT_MESSAGE(GetLocalHostType() == EHostType::Replicant, "Local HostType is not a Replicant");

	const unsigned int batchId = m_nextAuthorityBatchId++;
	if (replicatedEntities.empty())
	{
		return;
	}

	SMsgAuthorityChangeBatch batchData;
	batchData.m_batchId = batchId;
	batchData.m_shouldHaveAuthority = bHasAuthority;
	ENetMsgType msgType = ENetMsgType::AuthorityBatchBegin;

	using TEntityWithDefaultOwnedTokens = std::pair<CigPODWeakPtr<const CReplicatedEntity>, std::vector<unsigned short, TempAllocator<unsigned short>>>;
	std::vector<TEntityWithDefaultOwnedTokens, TempAllocator<TEntityWithDefaultOwnedTokens>> entitiesWithDefaultOwnedTokens;
	entitiesWithDefaultOwnedTokens.reserve(replicatedEntities.size());

	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : replicatedEntities)
	{
		const CReplicatedEntity* pEntity = pRepEnt.Get();
		if (pEntity->TestBoundToView(m_connectionId))
		{
			const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pEntity->GetEntityId());
			if (pRepEntView.IsValid() && pRepEntView.Get()->GetBindState() == EBindState::Bound)
			{
				SendEntitySnapshotFlush(pRepEntView);
			}

			if (bHasAuthority)
			{
				std::vector<unsigned short, TempAllocator<unsigned short>> defaultTokens = pEntity->GetDefaultOwnedTokens();
				if (!defaultTokens.empty())
				{
					entitiesWithDefaultOwnedTokens.emplace_back(pRepEnt, std::move(defaultTokens));
				}
			}

			if ((pEntity->GetFlags() & (ENTITY_FLAG_REPLICATION_ROOT | ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED)) == ENTITY_FLAG_REPLICATION_ROOT)
			{
				if (batchData.m_entities.size() == 15)
				{
					QueueNetMsg(CViewNetMsg<SMsgAuthorityChangeBatch>(msgType, batchData));
					batchData.m_entities.clear();
					msgType = ENetMsgType::AuthorityBatchAdd;
				}

				if (batchData.m_entities.size() < 15)
				{
					batchData.m_entities.push_back(pEntity->GetEntityId());
				}
				else
				{
					CRY_ASSERT_MESSAGE(false, "CFixedEntityIdVector::push_back() failing as array of size %u is full - NOT adding element", 15u);
				}
			}
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
				"Authority Change Failed",
				"Entity not bound to view - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ sessionId=\"$$\"",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pEntity->GetEntityId()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetLookupId().GetSalt()),
				cigTraceFld_text<cigTraceFldDef_Text>(pEntity->GetClass()->m_name),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(pEntity->GetClassCRC()),
				cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_index),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.m_salt),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().m_val),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()));
		}
	}

	if (msgType == ENetMsgType::AuthorityBatchBegin)
	{
		if (batchData.m_entities.empty())
		{
			return;
		}
		msgType = ENetMsgType::AuthorityBatch;
	}
	else
	{
		msgType = ENetMsgType::AuthorityBatchEnd;
	}

	QueueNetMsg(CViewNetMsg<SMsgAuthorityChangeBatch>(msgType, batchData));

	for (const TEntityWithDefaultOwnedTokens& entry : entitiesWithDefaultOwnedTokens)
	{
		for (uint16_t tokenId : entry.second)
		{
			STokenEventParams eventParams;
			eventParams.m_tokenId = tokenId;
			eventParams.m_eventType = static_cast<ESerializedTokenEventType>(2);
			SendTokenEvent(entry.first, eventParams);
		}
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgAuthorityBatch(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SMsgAuthorityChangeBatch instance;
	SSerializedMetaData<SMsgAuthorityChangeBatch>::VisitStruct(reader, instance);

	std::unordered_map<unsigned int, SAuthorityBatch>::iterator batchIt = m_receivingAuthorityBatches.end();
	if (msgTypeId == static_cast<unsigned int>(ENetMsgType::AuthorityBatch) ||
		msgTypeId == static_cast<unsigned int>(ENetMsgType::AuthorityBatchBegin))
	{
		const std::pair<std::unordered_map<unsigned int, SAuthorityBatch>::iterator, bool> insertResult =
			m_receivingAuthorityBatches.try_emplace(instance.m_batchId);
		CRY_ASSERT_MESSAGE(
			insertResult.second,
			"%s(%u) for duplicate batch=%u",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			instance.m_batchId);

		batchIt = insertResult.first;
		batchIt->second.m_modelEntitiesToChangeAuthority.reserve(4u * instance.m_entities.size());
		batchIt->second.m_shouldHaveAuthority = instance.m_shouldHaveAuthority;
	}
	else if (
		msgTypeId == static_cast<unsigned int>(ENetMsgType::AuthorityBatchAdd) ||
		msgTypeId == static_cast<unsigned int>(ENetMsgType::AuthorityBatchEnd))
	{
		batchIt = m_receivingAuthorityBatches.find(instance.m_batchId);
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(2),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
			"Message Type is Missing (Authority Change)",
			"Message type $$($$) from batch $$ is missing from switch statement",
			cigTraceFld_text<cigTraceFldDef_Name>(s_netMsgRouter.GetNetMsgTypeName(msgTypeId)),
			msgTypeId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>(instance.m_batchId));
	}

	if (batchIt != m_receivingAuthorityBatches.end())
	{
		SAuthorityBatch& batch = batchIt->second;
		for (const EntityId entityId : instance.m_entities)
		{
			const CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
			if (pRepEntView.IsValid())
			{
				const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView.Get()->GetReplicatedEntity();
				if ((pRepEnt.Get()->GetFlags() & (ENTITY_FLAG_REPLICATION_ROOT | ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED)) == ENTITY_FLAG_REPLICATION_ROOT)
				{
					batch.m_modelEntitiesToChangeAuthority.push_back(pRepEnt);
				}
			}
		}

		if (msgTypeId == static_cast<unsigned int>(ENetMsgType::AuthorityBatch) ||
			msgTypeId == static_cast<unsigned int>(ENetMsgType::AuthorityBatchEnd))
		{
			m_pReplicationModel->RecvChangeAuthorityBatch(
				shared_from_this(),
				batch.m_shouldHaveAuthority,
				eastl::span<const CigPODWeakPtr<const CReplicatedEntity>>(
					batch.m_modelEntitiesToChangeAuthority.data(),
					batch.m_modelEntitiesToChangeAuthority.size()));
			m_receivingAuthorityBatches.erase(batchIt);
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgGameContextInfo(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 17u);

	SNetworkNodeId remoteNodeId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_val", remoteNodeId.m_val);
	CryStringT<char> mapName;
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "mapName", mapName);
	CryStringT<char> gameMode;
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "gameMode", gameMode);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 18u);

	if (m_connectionInfo.m_remoteNetworkNodeId != remoteNodeId)
	{
		m_pChannel->SetRemoteNetworkNodeId(remoteNodeId);
	}

	m_pReplicationModel->RecvGameContextInfo(mapName.c_str(), gameMode.c_str());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgGameDataHashes(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 19u);

	SFileVersion version{};
	SerializedSerialize(reader, "v", version.v);

	uint32_t valuesMarker = 0;
	stream.ReadAlignedUInt32(valuesMarker);
	CRY_ASSERT(valuesMarker == 20u);

	SGameHashValues remoteValues;
	stream.ReadAlignedUInt32(remoteValues.m_gameVersion);
	stream.ReadAlignedUInt32(remoteValues.m_classRegistryCRC);
	stream.ReadAlignedUInt32(remoteValues.m_componentRegistryCRC);
	stream.ReadAlignedUInt32(remoteValues.m_dataCoreCRC);
	stream.ReadAlignedUInt32(remoteValues.m_entityArchetypesCRC);
	stream.ReadAlignedUInt32(remoteValues.m_objectContainersCRC);

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 21u);

	if ((remoteValues.m_gameVersion |
		remoteValues.m_classRegistryCRC |
		remoteValues.m_componentRegistryCRC |
		remoteValues.m_dataCoreCRC |
		remoteValues.m_entityArchetypesCRC |
		remoteValues.m_objectContainersCRC) == 0)
	{
		return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
	}

	const SGameHashValues localValues = CNetwork::Get()->GetGameVersion();
	if (localValues.m_gameVersion != remoteValues.m_gameVersion)
	{
		return SDisconnectionInfo(
			30060,
			"Game Version mismatch - local: <%u> remote: <%u>",
			localValues.m_gameVersion,
			remoteValues.m_gameVersion);
	}

	if (localValues.m_classRegistryCRC != remoteValues.m_classRegistryCRC)
	{
		return SDisconnectionInfo(
			30023,
			"Class registry CRC mismatch - local: <%u> remote: <%u>",
			localValues.m_classRegistryCRC,
			remoteValues.m_classRegistryCRC);
	}

	if (localValues.m_componentRegistryCRC != remoteValues.m_componentRegistryCRC)
	{
		return SDisconnectionInfo(
			30061,
			"Component registry CRC mismatch - local: <%u> remote: <%u>",
			localValues.m_componentRegistryCRC,
			remoteValues.m_componentRegistryCRC);
	}

	if (localValues.m_dataCoreCRC != remoteValues.m_dataCoreCRC)
	{
		return SDisconnectionInfo(
			30062,
			"DataCore CRC mismatch - local: <%u> remote: <%u>",
			localValues.m_dataCoreCRC,
			remoteValues.m_dataCoreCRC);
	}

	if (localValues.m_entityArchetypesCRC != remoteValues.m_entityArchetypesCRC)
	{
		return SDisconnectionInfo(
			30063,
			"Entity archetypes CRC mismatch - local: <%u> remote: <%u>",
			localValues.m_entityArchetypesCRC,
			remoteValues.m_entityArchetypesCRC);
	}

	if (localValues.m_objectContainersCRC != remoteValues.m_objectContainersCRC)
	{
		return SDisconnectionInfo(
			30064,
			"Object Containers CRC mismatch - local: <%u> remote: <%u>",
			localValues.m_objectContainersCRC,
			remoteValues.m_objectContainersCRC);
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgProcessInfo(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);

	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "processName", m_processName);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendGameNetMsgToServer(
	const SNetworkNodeId& fromNodeId,
	EntityId fromEntityId,
	CBitStream& stream)
{
	const size_t remainingBytes = (stream.GetBitSize() - stream.GetBitPos() + 7u) >> 3u;
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::GameMsgToServer),
		true,
		remainingBytes + 24u,
		[&fromNodeId, fromEntityId, &stream](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "m_val", fromNodeId.m_val);
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", fromEntityId);
			writer.GetStream().WriteBitStream(stream, stream.GetBitPos(), stream.GetBitSize() - stream.GetBitPos());
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgGameNetMsgToServer(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	SNetworkNodeId fromNodeId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_val", fromNodeId.m_val);
	EntityId fromEntityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "", fromEntityId);

	if (GetLocalHostType() == EHostType::Replicant)
	{
		m_pReplicationModel->RelayGameNetMsgToServer(this, reader);
	}
	else
	{
		m_pReplicationModel->RecvGameNetMsgToServer(fromNodeId, fromEntityId, reader);
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendGameNetMsgToClient(
	const SNetworkNodeId& nodeId,
	CBitStream& stream)
{
	const size_t remainingBytes = (stream.GetBitSize() - stream.GetBitPos() + 7u) >> 3u;
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::GameMsgToClient),
		true,
		remainingBytes + 16u,
		[&nodeId, &stream](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "m_val", nodeId.m_val);
			writer.GetStream().WriteBitStream(stream, stream.GetBitPos(), stream.GetBitSize() - stream.GetBitPos());
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgGameNetMsgToClient(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	SNetworkNodeId nodeId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_val", nodeId.m_val);

	if (GetLocalHostType() == EHostType::Replicant)
	{
		m_pReplicationModel->RelayGameNetMsgToClient(this, nodeId, reader);
	}
	else
	{
		m_pReplicationModel->RecvGameNetMsgToClient(nodeId, reader);
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendGameNetMsgBroadcast(
	const SNetworkNodeId& fromNodeId,
	CBitStream& stream)
{
	const size_t remainingBytes = (stream.GetBitSize() - stream.GetBitPos() + 7u) >> 3u;
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::GameMsgBroadcast),
		true,
		remainingBytes + 16u,
		[&fromNodeId, &stream](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "m_val", fromNodeId.m_val);
			writer.GetStream().WriteBitStream(stream, stream.GetBitPos(), stream.GetBitSize() - stream.GetBitPos());
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgGameNetMsgBroadcast(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	SNetworkNodeId fromNodeId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_val", fromNodeId.m_val);

	if (GetLocalHostType() == EHostType::Replicant)
	{
		m_pReplicationModel->RelayGameNetMsgBroadcast(this, reader);
	}
	else
	{
		m_pReplicationModel->RecvGameNetMsgBroadcast(fromNodeId, reader);
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

cig::rmq::ESendResult CReplicationViewNetworked::QueueNetMsg(
	CNetMsg&& msg,
	CigFixedSizeFunction<24, 0, void(bool)>&& deliveryCallback)
{
	return SendMsg(
		static_cast<unsigned int>(msg.GetMsgTypeId()),
		msg.IsReliable(),
		0u,
		[&msg](CSerializedStreamWriter& writer)
		{
			msg.WriteMessage(writer);
		},
		std::move(deliveryCallback));
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgSetDebugTerritoryName(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CryStringT<char> territoryName;
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "string", territoryName);
	gEnv->pCIGServices->OnSetTerritoryName(territoryName.c_str());
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendLocationResolutionRequest(const SSpawnResolutionRequest& requestData)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);
	if (m_connectionInfo.m_remoteHostType == EHostType::GameServer && !m_bDead)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::LocationResolutionRequest),
			true,
			496u,
			[&requestData](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<SSpawnResolutionRequest>::VisitStruct(writer, requestData);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgLocationResolutionRequest(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::GameServer);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SSpawnResolutionRequest requestData;
	SSerializedMetaData<SSpawnResolutionRequest>::VisitStruct(reader, requestData);

	if (CSpawnResolutionNetworkBridge* pBridge = m_pReplicationModel->GetSpawnResolutionNetworkBridge())
	{
		pBridge->AddToServiceQueue(std::move(requestData), weak_from_this());
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendLocationResolutionCancellation(const CryGUID& requestId)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);
	if (m_connectionInfo.m_remoteHostType == EHostType::GameServer && !m_bDead)
	{
		SendMsg(
			static_cast<unsigned int>(ENetMsgType::LocationResolutionCancellation),
			true,
			16u,
			[&requestId](CSerializedStreamWriter& writer)
			{
				SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "", requestId);
			},
			CigFixedSizeFunction<24, 0, void(bool)>());
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgLocationResolutionCancellation(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::GameServer);

	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CryGUID requestId;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "", requestId);

	if (CSpawnResolutionNetworkBridge* pBridge = m_pReplicationModel->GetSpawnResolutionNetworkBridge())
	{
		pBridge->CancelLocationResolutionRequest(requestId, weak_from_this());
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendLocationResolutionResult(
	const CryGUID& requestId,
	SSpawnResolutionResult&& result)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::GameServer);
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant || m_bDead)
	{
		return;
	}

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
		"Send Resolve Player Location Result",
		"A player location request has been completed. Code[$$] ShouldRetry[$$]",
		static_cast<unsigned int>(result.m_resultCode),
		result.m_shouldRetry);

	SendMsg(
		static_cast<unsigned int>(ENetMsgType::LocationResolutionResult),
		true,
		18u,
		[&requestId, &result](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<CryGUID>::AcceptVisitor(writer, "", requestId);
			SerializedSerialize(writer, "m_resultCode", result.m_resultCode);
			writer.GetStream().WriteBit(result.m_shouldRetry);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgLocationResolutionResult(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	CRY_ASSERT(GetLocalHostType() == EHostType::Replicant);

	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	if (CSpawnResolutionClient* pSpawnResolutionClient = m_pReplicationModel->GetSpawnResolutionClient())
	{
		CryGUID requestId;
		SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "", requestId);

		SSpawnResolutionResult resultData;
		resultData.m_resultCode = SSpawnResolutionResult::EResultCode::ErrorGeneral;
		resultData.m_shouldRetry = false;
		SerializedSerialize(reader, "m_resultCode", resultData.m_resultCode);
		resultData.m_shouldRetry = reader.GetStream().ReadBit();

		pSpawnResolutionClient->RecvLocationResolutionResult(weak_from_this(), requestId, std::move(resultData));
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendBlockGameSimulationPause()
{
	CRY_ASSERT(GetRemoteHostType() == EHostType::GameClient);
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BlockGameSimulation),
		true,
		1u,
		[](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteBit(true);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

void CReplicationViewNetworked::SendBlockGameSimulationResume()
{
	CRY_ASSERT(GetRemoteHostType() == EHostType::GameClient);
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::BlockGameSimulation),
		true,
		1u,
		[](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteBit(false);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgBlockGameSimulation(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	const bool bBlock = reader.GetStream().ReadBit();
	m_pReplicationModel->RecvBlockGameSimulation(bBlock);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendTeleportEntity(const SEntityTeleportParams& params)
{
	if (GetLocalHostType() == EHostType::GameServer)
	{
		QueueNetMsg(CEntityTeleportMsg(&params));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"Invalid Teleport (Host Type)",
			"Only servers can request a teleport");
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgTeleportEntity(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a GameServer - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	CBitStream& stream = reader.GetStream();
	uint32_t beginMarker = 0;
	stream.ReadAlignedUInt32(beginMarker);
	CRY_ASSERT(beginMarker == 26u);

	SEntityTeleportParams params;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "requestId", params.m_requestId);
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "entityToTeleportId", params.m_entityToTeleportId);
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "requestedParentId", params.m_requestedParentId);
	stream.ReadAlignedUInt32(params.m_parentAttachId);
	SSerializedMetaData<Quat_tpl<double>>::VisitStruct(reader, params.m_parentRelativeTransform.q);
	SSerializedMetaData<Vec3_tpl<double>>::AcceptVisitor(reader, "t", params.m_parentRelativeTransform.t);
	stream.ReadAlignedDouble(params.m_parentRelativeTransform.s);

	uint32_t overridesMarker = 0;
	stream.ReadAlignedUInt32(overridesMarker);
	CRY_ASSERT(overridesMarker == 27u);

	uint32_t numOverrides = 0;
	stream.ReadVarInt(numOverrides);
	for (uint32_t overrideIndex = 0; overrideIndex < numOverrides; ++overrideIndex)
	{
		uint32_t entityMarker = 0;
		stream.ReadAlignedUInt32(entityMarker);
		CRY_ASSERT(entityMarker == 28u);

		EntityId snapshotEntityId;
		SSerializedMetaData<EntityId>::AcceptVisitor(reader, "snapshotEntityId", snapshotEntityId);

		const std::shared_ptr<CEntitySnapshotBinary> pSnapshot = std::make_shared<CEntitySnapshotBinary>();
		params.m_snapshotOverrides.emplace(snapshotEntityId, pSnapshot);

		uint32_t numProperties = 0;
		stream.ReadVarInt(numProperties);
		for (uint32_t propIndex = 0; propIndex < numProperties; ++propIndex)
		{
			uint32_t propBeginMarker = 0;
			stream.ReadAlignedUInt32(propBeginMarker);
			CRY_ASSERT(propBeginMarker == 29u);

			uint32_t nameHash = 0;
			uint32_t typeId = 0;
			stream.ReadAlignedUInt32(nameHash);
			stream.ReadAlignedUInt32(typeId);

			uint32_t entryBytes = 0;
			stream.ReadVarInt(entryBytes);
			CSerializedBuffer buffer;
			buffer.resize(entryBytes);
			if (entryBytes != 0)
			{
				stream.ReadBytes(buffer.data(), entryBytes);
			}

			pSnapshot->m_binary.Set(nameHash, typeId, eSVF_None, std::move(buffer));

			uint32_t propEndMarker = 0;
			stream.ReadAlignedUInt32(propEndMarker);
			CRY_ASSERT(propEndMarker == 30u);
		}

		uint32_t entityEndMarker = 0;
		stream.ReadAlignedUInt32(entityEndMarker);
		CRY_ASSERT(entityEndMarker == 31u);
	}

	uint32_t endMarker = 0;
	stream.ReadAlignedUInt32(endMarker);
	CRY_ASSERT(endMarker == 32u);

	m_pReplicationModel->RecvTeleportEntity(shared_from_this(), params);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendTeleportCompleteNotification(SEntityTeleportResult&& result)
{
	QueueNetMsg(CViewNetMsg<SEntityTeleportResult>(ENetMsgType::EntityTeleportNotification, result));
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgTeleportEntityNotification(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::Replicant)
	{
		return SDisconnectionInfo(
			30057,
			"%s(%u) sent from a remote host that isn't a replicant - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	SEntityTeleportResult teleportResult;
	SSerializedMetaData<CryGUID>::AcceptVisitor(reader, "m_requestId", teleportResult.m_requestId);
	SerializedSerialize(reader, "m_resultCode", teleportResult.m_resultCode);
	m_pReplicationModel->RecvTeleportCompleteNotification(teleportResult);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendReleasePlayerFromShard(
	EntityId playerId,
	const SDisconnectionInfo& disconnection,
	const std::vector<SStowRequest>& stowRequests)
{
	const size_t approxSize = (50u * stowRequests.size()) + disconnection.m_debugReason.length() + 17u;
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::ReleasePlayerFromShard),
		true,
		approxSize,
		[playerId, &disconnection, &stowRequests](CSerializedStreamWriter& writer)
		{
			SSerializedMetaData<EntityId>::AcceptVisitor(writer, "", playerId);
			SerializedSerialize(writer, "uTraceId", disconnection.m_traceId.uTraceId);
			SerializedSerialize(writer, "uTraceParentId", disconnection.m_traceId.uTraceParentId);
			SerializedSerialize(writer, "uSpanId", disconnection.m_traceId.uSpanId);
			SerializedSerialize(writer, "uParentSpanId", disconnection.m_traceId.uParentSpanId);

			CBitStream& stream = writer.GetStream();
			stream.WriteAlignedUInt32(static_cast<uint32_t>(disconnection.m_cause));
			SSerializedMetaData<CryStringT<char>>::AcceptVisitor(writer, "", disconnection.m_debugReason);

			stream.WriteVarInt(static_cast<uint32_t>(stowRequests.size()));
			for (const SStowRequest& stowRequest : stowRequests)
			{
				SSerializedMetaData<SStowRequest>::VisitStruct(writer, stowRequest);
			}
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgReleasePlayerFromShard(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	EntityId playerEntityId;
	SSerializedMetaData<EntityId>::AcceptVisitor(reader, "playerEntityId", playerEntityId);

	STraceId traceId{};
	SSerializedMetaData<STraceId>::VisitStruct(reader, traceId);

	bool hasTraceId = false;
	for (uint8_t byte : traceId.uTraceId)
	{
		if (byte != 0)
		{
			hasTraceId = true;
			break;
		}
	}

	if (hasTraceId)
	{
		STraceScope::Push(traceId);
	}

	int32_t cause = 0;
	reader.GetStream().ReadAlignedInt32(cause);

	CryStringT<char> disconnectionReason;
	SSerializedMetaData<CryStringT<char>>::AcceptVisitor(reader, "disconnectionReason", disconnectionReason);

	std::vector<SStowRequest, TempAllocator<SStowRequest>> stowRequests;
	SerializedSerialize(reader, "stowRequests", stowRequests);

	SDisconnectionInfo disconnectionInfo(cause, std::move(disconnectionReason));
	m_pReplicationModel->RecvReleasePlayerFromShard(
		playerEntityId,
		disconnectionInfo,
		eastl::span<const SStowRequest>(stowRequests.data(), stowRequests.size()));

	if (hasTraceId)
	{
		STraceScope::Pop();
	}

	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}

void CReplicationViewNetworked::SendLoadBalancingCost(float loadBalancingCost)
{
	SendMsg(
		static_cast<unsigned int>(ENetMsgType::LoadBalancingCost),
		false,
		4u,
		[loadBalancingCost](CSerializedStreamWriter& writer)
		{
			uint32_t rawScore = 0;
			std::memcpy(&rawScore, &loadBalancingCost, sizeof(rawScore));
			writer.GetStream().WriteAlignedUInt32(rawScore);
		},
		CigFixedSizeFunction<24, 0, void(bool)>());
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewNetworked::RecvMsgLoadBalancingCost(
	unsigned int msgTypeId,
	CSerializedStreamReader& reader)
{
	if (m_connectionInfo.m_remoteHostType != EHostType::GameServer)
	{
		return SDisconnectionInfo(
			30058,
			"%s(%u) sent from a remote host that isn't a game server - connection={%u, %u}",
			s_netMsgRouter.GetNetMsgTypeName(msgTypeId),
			msgTypeId,
			m_connectionId.m_index,
			m_connectionId.m_salt);
	}

	uint32_t rawScore = 0;
	reader.GetStream().ReadAlignedUInt32(rawScore);
	float loadBalancingScore = 0.0f;
	std::memcpy(&loadBalancingScore, &rawScore, sizeof(loadBalancingScore));

	m_pReplicationModel->RecvLoadBalancingScore(shared_from_this(), loadBalancingScore);
	return CigOptionalErrorResult<SDisconnectionInfo>(SUCCESS);
}
