#pragma once

#include <map>
#include <EASTL/span.h>
#include <EASTL/vector.h>
#include <CryNetwork/INetwork.h>
#include <CryNetwork/Structs/SUnitRequest.h>
#include <CrySystem/ICIGServices.h>
#include <CrySystem/TimeValue.h>

struct IShardSupervisorServiceListener;
struct SDisconnectionInfo;
struct SNetworkNodeId;
struct SOutgoingConnectionParams;
struct SPlayerInfo;
struct SPushSystemTopics;

namespace cig::Protocols::Private::gim
{
	class AddGameServerRequest;
	class AddGameServerResponse;
	class GameServerAuthorizePlayerRequest;
	class GameServerAuthorizePlayerResponse;
	class GameServerConstructInstanceRequest;
	class GameServerConstructInstanceResponse;
	class GameServerDeauthorizePlayerRequest;
	class GameServerDeauthorizePlayerResponse;
	class GameServerDestructInstanceRequest;
	class GameServerDestructInstanceResponse;
	class GameServerInstanceEvent;
	class GameServerServerForceRestart;
	class PlayerDisconnectRecoveryInfo;
	class PlayerInstanceConnectNotification;
	class PlayerInstanceDisconnectNotification;
}

struct IShardSupervisorService
{
	virtual void RegisterListener(IShardSupervisorServiceListener* listener, const char* name) = 0;
	virtual void UnregisterListener(IShardSupervisorServiceListener* listener) = 0;
	virtual void ConnectToDiffusionServices() = 0;
	virtual bool ShouldRegisterWithMatchmaking() const = 0;
	virtual void OnConnectedToShard(const CryStringT<char>& shardId, const CryStringT<char>& instanceId, const CryStringT<char>& owner, CryStringT<char>& result) = 0;
	virtual void OnServerDisconnect(EDisconnectionCause cause, CTimeValue uptime, bool readyToStream) = 0;
	virtual void OnDisconnectedFromShard(const CryStringT<char>& shardId, const SDisconnectionInfo& disconnection, bool remote) = 0;
	virtual bool HasShardBeenSeeded() const = 0;
	virtual void OnShardSeedingSuccess(const char* shardId) = 0;
	virtual void GetSeedingRequest(ISeedingService::SSeedShardRequest& request) = 0;
	virtual void AnnouncePresence() = 0;
	virtual void GetOutgoingConnectionParameters(SOutgoingConnectionParams& parameters) = 0;
	virtual const char* GetMapName() const = 0;
	virtual const char* GetGameMode() const = 0;
	virtual void SetLocalNetworkNodeId(SNetworkNodeId nodeId) = 0;
	virtual void SetScalingProposal(const eastl::vector<SUnitRequest, eastl::allocator>& proposal) = 0;
	virtual bool IsShardCapacityLimited() const = 0;
	virtual bool OnRecvGameServerConstructInstanceRequest(const cig::Protocols::Private::gim::GameServerConstructInstanceRequest& request) = 0;
	virtual bool OnSendGameServerConstructInstanceResponse(const cig::Protocols::Private::gim::GameServerConstructInstanceResponse& response) = 0;
	virtual bool OnRecvGameServerDestructInstanceRequest(const cig::Protocols::Private::gim::GameServerDestructInstanceRequest& request) = 0;
	virtual bool OnSendGameServerDestructInstanceResponse(const cig::Protocols::Private::gim::GameServerDestructInstanceResponse& response) = 0;
	virtual bool OnSendAddGameServerRequest(const cig::Protocols::Private::gim::AddGameServerRequest& request) = 0;
	virtual bool OnRecvAddGameServerResponse(const cig::Protocols::Private::gim::AddGameServerResponse& response) = 0;
	virtual bool OnRecvGameServerAuthorizePlayerRequest(const cig::Protocols::Private::gim::GameServerAuthorizePlayerRequest& request) = 0;
	virtual bool OnSendGameServerAuthorizePlayerResponse(const cig::Protocols::Private::gim::GameServerAuthorizePlayerResponse& response) = 0;
	virtual bool OnRecvGameServerDeauthorizePlayerRequest(const cig::Protocols::Private::gim::GameServerDeauthorizePlayerRequest& request) = 0;
	virtual bool OnSendGameServerDeauthorizePlayerResponse(const cig::Protocols::Private::gim::GameServerDeauthorizePlayerResponse& response) = 0;
	virtual bool OnRecvPlayerDisconnectRecoveryInfo(const cig::Protocols::Private::gim::PlayerDisconnectRecoveryInfo& info) = 0;
	virtual bool OnRecvGameServerServerForceRestart(const cig::Protocols::Private::gim::GameServerServerForceRestart& request) = 0;
	virtual bool OnSendPlayerInstanceConnectNotification(const cig::Protocols::Private::gim::PlayerInstanceConnectNotification& notification) = 0;
	virtual bool OnSendPlayerInstanceDisconnectNotification(const cig::Protocols::Private::gim::PlayerInstanceDisconnectNotification& notification) = 0;
	virtual bool OnSendGameServerInstanceEvent(const cig::Protocols::Private::gim::GameServerInstanceEvent& event) = 0;
	virtual void SetLoading(bool loading) = 0;
	virtual void SetStatus(CryStringT<char>&& status) = 0;
	virtual void OnServerReady() = 0;
	virtual bool SendGimReport() = 0;
	virtual void GetConnectedPlayers(std::map<int, SPlayerInfo>& players) = 0;
	virtual void AddForeignStowTopic(SPushSystemTopics& topics, const char* topic) = 0;
	virtual void SendForeignStowNotification(const char* topic, eastl::span<EntityId> entities) = 0;

protected:
	virtual ~IShardSupervisorService() = default;
};
