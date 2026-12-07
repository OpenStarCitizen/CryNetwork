#pragma once

#include "BandwidthCalculator.h"
#include "ConnectionIdManager.h"
#include "Encryption/EllipticCurveKeyExchange.h"
#include "Encryption/ICrypto.h"
#include "Packet.h"
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

class CNetNub;
class CReplicationViewNetworked;
class IDatagramSocket;
class IGameChannel_Deprecated;
struct INetDumpLogger;

struct SClientConnectionInfo
{
	CryStringT<char> m_sessionGuid;
	SNetworkNodeId m_remoteNodeId = INVALID_NETWORK_NODE_ID;
	EntityId m_playerGEID = 0;
	int32_t m_accountId = 0;
	CryStringT<char> m_nickname;
	CryStringT<char> m_serviceId;
	CryStringT<char> m_unitClaimLabel;
};

struct SAdditionalClientConnectionInfo
{
	CryStringT<char> m_trackingMetricsId;
	std::vector<int16_t> m_rsiBadges;
};

struct SConnectionParams
{
	SClientConnectionInfo m_info;
	std::optional<SAdditionalClientConnectionInfo> m_additionalInfo;
};

struct SNetChannelStats
{
	CryStringT<char> m_name;
	float m_ping = 0.0f;
	float m_pingSmoothed = 0.0f;
	float m_bitsPerSecondRecv = 0.0f;
	float m_bitsPerSecondSent = 0.0f;
	float m_packetSendRate = 0.0f;
	float m_packetRecvRate = 0.0f;
	float m_packetLossRate = 0.0f;
};

struct INetChannel_Deprecated
{
	virtual void Disconnect(SDisconnectionInfo&& disconnection) = 0;
	virtual float GetPing(bool smoothed) const = 0;
	virtual bool IsLocal() const = 0;
	virtual bool IsConnectionEstablished() const = 0;
	virtual CryStringT<char> GetRemoteAddressString() const = 0;
	virtual const char* GetNickname() const = 0;
	virtual int GetAccountID() const = 0;
	virtual EntityId GetPlayerGEID() const = 0;
	virtual SNetworkNodeId GetRemoteNetworkNodeId() const = 0;
	virtual EContextViewState GetContextViewState() const = 0;
	virtual const SConnectionId& GetConnectionId() const = 0;
};

class CNetChannel : public INetChannel_Deprecated, public std::enable_shared_from_this<CNetChannel>
{
public:
	enum class ETimerCallbackFlag : uint16_t
	{
		UpdateStats = 0x1,
		Connect = 0x2,
		KeepAlive = 0x4,
		Inactivity = 0x8,
		DisconnectTimeout = 0x10,
		DisconnectResend = 0x20,
		Ping = 0x40,
		CompressionStats = 0x80
	};

	enum class EChannelStatus : int8_t
	{
		Connecting = 0,
		Connected = 1,
		Disconnecting = 2,
		Disconnected = 3
	};

	struct SStatistics
	{
		float m_bitsPerSecondUp = 0.0f;
		float m_bitsPerSecondDown = 0.0f;
	};

	CNetChannel(const CNetAddress& ipRemote, SConnectionParams params, EHostType remoteHostType, CNetNub* pNub, std::shared_ptr<IDatagramSocket> pSocket);
	~CNetChannel();

	void Disconnect(SDisconnectionInfo&& disconnection) override;
	float GetPing(bool smoothed) const override;
	bool IsLocal() const override;
	bool IsConnectionEstablished() const override;
	CryStringT<char> GetRemoteAddressString() const override;
	const char* GetNickname() const override;
	int GetAccountID() const override;
	EntityId GetPlayerGEID() const override;

	SNetworkNodeId GetRemoteNetworkNodeId() const override
	{
		return m_params.m_info.m_remoteNodeId;
	}

	const SConnectionParams& GetConnectionParams() const
	{
		return m_params;
	}

	EContextViewState GetContextViewState() const override;

	const SConnectionId& GetConnectionId() const override
	{
		return m_connectionId;
	}

	bool IsSuicidal() const
	{
		return m_status.load() >= EChannelStatus::Disconnecting;
	}

	bool IsDead() const
	{
		return m_status.load() == EChannelStatus::Disconnected;
	}

	const CNetAddress& GetRemoteIp() const
	{
		return m_remoteIp;
	}

	CNetAddress GetLocalIp() const
	{
		return m_pSocket->GetBoundAddress();
	}

	SStatistics GetStatistics() const
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelLock, "struct CNetChannel::SStatistics __cdecl CNetChannel::GetStatistics(void) const");
		return m_statistics;
	}

	void OnWritable()
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::OnWritable(void)");
		if (m_status.load() < EChannelStatus::Disconnecting && m_pReplicationView != nullptr)
		{
			m_pReplicationView->OnWritable();
		}
	}

	void ReleaseGameChannel()
	{
		if (m_pGameChannel != nullptr)
		{
			CRY_ASSERT(cigIsMainThread());
			const SDisconnectionInfo info = m_disconnectionInfo.has_value()
				? m_disconnectionInfo.value()
				: SDisconnectionInfo(eDC_NetChannelDestroyed, "Channel Destroyed");
			m_pGameChannel->OnDisconnect(info);
			m_pGameChannel.reset();
		}
	}

	const CNetAddress& GetRemoteAddress() const
	{
		return m_remoteIp;
	}

	EHostType GetRemoteHostType() const
	{
		return m_remoteHostType;
	}

	const CTimeValue& GetInitTime() const
	{
		return m_initTime;
	}

	const std::shared_ptr<IDatagramSocket>& GetSocket() const
	{
		return m_pSocket;
	}

	const std::shared_ptr<CReplicationViewNetworked>& GetReplicationView() const
	{
		return m_pReplicationView;
	}

	_smart_ptr<IGameChannel_Deprecated> GetGameChannel() const
	{
		return m_pGameChannel;
	}

	void SetGameChannel(IGameChannel_Deprecated* pGameChannel)
	{
		m_pGameChannel = pGameChannel;
	}

	void GetChannelStatistics(CTimeValue asyncTime, SNetChannelStats& stats) const;
	ESocketResult Send(CPacket& packet);
	ESocketResult SendEncrypted(CPacket& packet);
	ESocketResult SendCompressedAndEncrypted(CPacket& packet);
	void SetRemoteNetworkNodeId(SNetworkNodeId nodeId);
	void ProcessPacket(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& pPacket);
	void SendAntiCheatPacket(EPacketType packetType, const eastl::basic_string_view<char>& message);
	static bool ProcessConnectRequestHeader(CNetNub* pNub, CNetChannel* pChannel, const CNetAddress& remoteIp, CPacket& packet, CryStringT<char>& sessionGuidOut, SNetworkNodeId& nodeIdOut, CryStringT<char>& serviceIdOut);
	void NetDumpConnection(INetDumpLogger& logger);

private:
	friend class CAntiCheatClient;
	friend class CAntiCheatServer;
	friend class CNetNub;

	using TTimerCallback = void (CNetChannel::*)(CTimeValue);

	void WriteAdmissionToken(CPacket& packet) const;
	ESocketResult SendToSocket(CPacket& packet);
	ESocketResult SendEmptyPacketOfType(EPacketType type);
	void QueueTimerCallback(ETimerCallbackFlag flag, CTimeValue expiryTime, TTimerCallback pCallback);
	void UpdateStatsTimerCallback(CTimeValue asyncExpiryTime);
	void PingTimerCallback(CTimeValue asyncExpiryTime);
	void ProcessAntiCheatServer(CBitStream& stream);
	void ConnectTimerCallback(CTimeValue asyncExpiryTime);
	void SendConnectRequest();
	void ProcessConnectRequestBody(std::unique_ptr<CPacket>&& pPacket);
	void SendConnectAck();
	void ProcessConnectAck(std::unique_ptr<CPacket>&& pPacket);
	void CompleteConnection();
	void KeepAliveTimerCallback(CTimeValue asyncExpiryTime);
	void InactivityTimerCallback(CTimeValue asyncExpiryTime);
	void DisconnectImpl();
	void DisconnectTimerCallback(CTimeValue asyncExpiryTime);
	void DisconnectResendTimerCallback(CTimeValue asyncExpiryTime);
	static void WriteDisconnectPacket(const SDisconnectionInfo& disconnection, CPacket& packet);
	void SendDisconnect();
	void ProcessDisconnect(std::unique_ptr<CPacket>&& pPacket);
	void OnDisconnectionCompleted();
	void SendPing();
	void ProcessPing(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& pPingPacket);
	void ProcessPong(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& pPacket);
	void CompressionStatsTimerCallback(CTimeValue asyncExpiryTime);
	void SendDisconnectionAnalytics(const SDisconnectionInfo& disconnection);

	uint16_t m_timerCallbackFlags = 0;
	const CNetAddress m_remoteIp;
	SConnectionParams m_params;
	const EHostType m_remoteHostType;
	const bool m_isLocal;
	const CTimeValue m_initTime;
	const SConnectionId m_connectionId;
	const CryStringT<char> m_channelName;
	CNetNub* const m_pNub;
	const std::shared_ptr<IDatagramSocket> m_pSocket;
	CIGCriticalSection m_channelLock;
	CEllipticCurveKeyExchange m_encryptionKeyExchange;
	CEllipticCurveKeyExchange m_decryptionKeyExchange;
	CEllipticCurveKeyExchange m_initializationVectorExchange;
	std::atomic<EChannelStatus> m_status;
	CTimeValue m_lastSendTime;
	CTimeValue m_lastRecvTime;
	SAdmissionTokenCache m_lastAdmissionToken;
	_smart_ptr<IGameChannel_Deprecated> m_pGameChannel;
	std::shared_ptr<CReplicationViewNetworked> m_pReplicationView;
	std::optional<SDisconnectionInfo> m_disconnectionInfo;
	SStatistics m_statistics;
	CPingCalculator m_ping;
	CPacketRateCalculator m_sentPacketCalculator;
	CPacketRateCalculator m_recvPacketCalculator;
	std::unique_ptr<ICrypto> m_pEncrypter;
	std::unique_ptr<ICrypto> m_pDecrypter;
	SInitVector m_arrEncInitVector;
	SInitVector m_arrDecInitVector;
	SEndpointPacketCompressionStats m_compressionStats;
	SEndpointPacketCompressionStats m_decompressionStats;
	bool m_bIsClientConnectedToAntiCheatServer = false;
};
