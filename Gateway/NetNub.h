#pragma once

#include "NetChannel.h"
#include "Packet.h"
#include <cstdint>
#include <map>
#include <memory>
#include <vector>

class CNetTimer;
class IGameNub_Deprecated;
struct SNetworkProfilingStats;

struct SIncomingConnectionParams
{
	SClientConnectionInfo m_info;
	std::optional<SAdditionalClientConnectionInfo> m_additionalInfo;
	CigFunction<void()> m_failureCallback;
};

struct SOutgoingConnectionParams
{
	SClientConnectionInfo m_info;
	std::optional<SAdditionalClientConnectionInfo> m_additionalInfo;
	CryStringT<char> m_address;
	SNetworkNodeId m_localNodeId = INVALID_NETWORK_NODE_ID;
};

struct SNetNubConfig : public StartupConfig::IConfig
{
private:
	explicit SNetNubConfig(StartupConfig::IConfigManager* pManager)
		: StartupConfig::IConfig(pManager, "net_gl", "nub", "Configuration for the Network Nub")
		, admission_key_rotation_interval(this, "admission_key_rotation_interval", 300.0f)
		, nub_token_validation_enabled(this, "nub_token_validation_enabled", true)
		, bpf_token_validation_enabled(this, "bpf_token_validation_enabled", true)
		, bpf_pin_path(this, "bpf_pin_path", "/sys/fs/bpf/cig/sc")
	{
	}

public:
	StartupConfig::SValue<float> admission_key_rotation_interval;
	StartupConfig::SValue<bool> nub_token_validation_enabled;
	StartupConfig::SValue<bool> bpf_token_validation_enabled;
	StartupConfig::SValue<const char*> bpf_pin_path;
};

struct INetNub_Deprecated
{
	struct SStatistics
	{
		float m_bitsPerSecondUp = 0.0f;
		float m_bitsPerSecondDown = 0.0f;
		uint32_t m_numClientsConnecting = 0;
		uint32_t m_numClientsConnected = 0;
		uint32_t m_numClientsInGame = 0;
	};

	virtual ~INetNub_Deprecated() = default;
	virtual void DeleteNub(SDisconnectionInfo&& disconnection) = 0;
	virtual bool ConnectTo(const SOutgoingConnectionParams& connectionParams) = 0;
	virtual SStatistics GetStatistics() const = 0;
	virtual void ExpectIncomingConnection(const SIncomingConnectionParams& params) = 0;
	virtual int GetNumChannels() const = 0;
	virtual bool GetIsServerMeshEnabled() const = 0;
};

class CNetNub : public INetNub_Deprecated
{
public:
	struct SAddressPairKey
	{
		CNetAddress m_local;
		CNetAddress m_remote;
	};

	struct SLocalAddressRangeKey
	{
		CNetAddress m_local;
	};

	struct SChannelMapComparison
	{
		using is_transparent = void;

		bool operator()(const SAddressPairKey& a, const SAddressPairKey& b) const
		{
			return a.m_local < b.m_local || (a.m_local == b.m_local && a.m_remote < b.m_remote);
		}

		bool operator()(const SAddressPairKey& a, const SLocalAddressRangeKey& b) const
		{
			return a.m_local < b.m_local;
		}

		bool operator()(const SLocalAddressRangeKey& a, const SAddressPairKey& b) const
		{
			return a.m_local < b.m_local;
		}
	};

	class CSocketGroup : public IDatagramListener
	{
	public:
		CSocketGroup(CNetNub* pNub, EHostType remoteHostType)
			: m_nub(pNub)
			, m_remoteHostType(remoteHostType)
		{
		}

		~CSocketGroup() override;

		void AddSocket(std::shared_ptr<IDatagramSocket> pSocket);
		void GetSocketUsage(std::map<uint16_t, uint32_t, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, uint32_t>>>& usage) const;
		void OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket) override;
		void OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection) override;
		void OnWritable(IDatagramSocket& socket) override;

		std::vector<std::shared_ptr<IDatagramSocket>> m_sockets;
		CNetNub* m_nub = nullptr;
		const EHostType m_remoteHostType;
		uint32_t m_roundRobinCounter = 0;
	};

	explicit CNetNub(CNetTimer& netTimer);
	~CNetNub() override;

	void Init();
	void Shutdown();
	uint16_t GetServerBindPort() const;
	uint16_t GetServiceBindPort() const;
	void SetGameNubs(IGameNub_Deprecated* pGameServerNub, IGameNub_Deprecated* pGameClientNub);
	void DeleteNub(SDisconnectionInfo&& disconnection) override;
	bool ConnectTo(const SOutgoingConnectionParams& connectionParams) override;
	void GetProfilingStatistics(SNetworkProfilingStats& stats);
	int GetNumChannels() const override;
	SStatistics GetStatistics() const override;
	bool GetIsServerMeshEnabled() const override;
	void OnStartNetworkFrame();
	void ExpectIncomingConnection(const SIncomingConnectionParams& params) override;
	void NetDumpConnection();
	void NetworkTick();
	void SendDisconnectInfoImmediate_UNSAFE(const SDisconnectionInfo& disconnection) const;
	void GetTrustedPortUsage(std::map<uint16_t, uint32_t, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, uint32_t>>>& usage) const;
	void GetUntrustedPortUsage(std::map<uint16_t, uint32_t, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, uint32_t>>>& usage) const;

	void OnReleaseGameChannel(std::shared_ptr<CNetChannel>&& pChannel)
	{
		CryAutoLock<CIGCriticalSection> lock(m_releaseGameChannelsLock, "void __cdecl CNetNub::OnReleaseGameChannel(class std::shared_ptr<class CNetChannel> &&)");
		stl::emplace_back_unique(m_releaseGameChannels, std::move(pChannel));
	}

	void OnChannelBeginDisconnect(CigFixedSizeFunction<16, 0, void()>&& callback)
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelsPendingDisconnectLock, "void __cdecl CNetNub::OnChannelBeginDisconnect(class CigFixedSizeFunction<16,0,void __cdecl(void)> &&)");
		m_channelsPendingDisconnect.push_back(std::move(callback));
	}

	void OnChannelDisconnected(std::shared_ptr<CNetChannel>&& pChannel)
	{
		if (pChannel == nullptr || pChannel->IsDead())
		{
			CryAutoLock<CIGCriticalSection> lock(m_disconnectedChannelsLock, "void __cdecl CNetNub::OnChannelDisconnected(class std::shared_ptr<class CNetChannel> &&)");
			stl::emplace_back_unique(m_disconnectedChannels, std::move(pChannel));
		}
	}

private:
	friend class CNetChannel;

	using TTimerCallback = void (CNetNub::*)(CTimeValue);

	void QueueTimerCallback(CTimeValue expiryTime, TTimerCallback pCallback)
	{
		m_netTimer->AddTimer(
			expiryTime,
			[this, pCallback](CTimeValue asyncExpiryTime)
			{
				(this->*pCallback)(asyncExpiryTime);
			});
	}

	void GetNetworkInfo();
	void DetermineBindAddresses();
	void CreateSocketGroups();
	void StatsTimerCallback(CTimeValue asyncExpiryTime);
	void AdmissionKeyRotationTimerCallback(CTimeValue asyncExpiryTime);
	void OnPacket(CTimeValue asyncRecvTime, CSocketGroup& socketGroup, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket);
	std::shared_ptr<CNetChannel> GetChannelForSocketAndRemoteAddress(const IDatagramSocket& socket, const CNetAddress& remoteIp) const;
	std::vector<std::shared_ptr<CNetChannel>, TempAllocator<std::shared_ptr<CNetChannel>>> GetChannelsForSocket(const IDatagramSocket& socket) const;
	std::shared_ptr<CNetChannel> CreateChannel(const CNetAddress& remoteIp, const SConnectionParams& params, std::shared_ptr<IDatagramSocket> pSocket, EHostType remoteHostType, bool bIsIncomingConnection);
	void ProcessChannelsPendingDisconnect();
	void ProcessDisconnectedChannels();

	const SNetNubConfig* m_config = nullptr;
	CNetTimer* m_netTimer = nullptr;
	INetNub_Deprecated::SStatistics m_statistics;
	mutable CIGRWLock m_statisticsLock;
	CNetAddress m_bindAddressGame;
	CNetAddress m_bindAddressService;
	uint16_t m_boundPortGameClient = 0;
	uint16_t m_boundPortGameServer = 0;
	uint16_t m_boundPortService = 0;
	CSocketGroup m_trustedListeningSockets;
	CSocketGroup m_untrustedListeningSockets;
	CSocketGroup m_connectingSockets;
	CSocketGroup m_localConnectingSockets;
	mutable CIGRWLock m_gameNubsLock;
	IGameNub_Deprecated* m_pGameServerNub = nullptr;
	IGameNub_Deprecated* m_pGameClientNub = nullptr;
	SAdmissionKeyRing m_admissionKeyRing;
	uint32_t m_admissionKeyIndex = 0;
	const uint8_t m_instanceId = 0;
	std::map<CryStringT<char>, SIncomingConnectionParams, stl::less_stricmp<CryStringT<char>>> m_incomingConnectionMap;
	CIGCriticalSection m_incomingConnectionLock;
	std::map<SAddressPairKey, std::shared_ptr<CNetChannel>, SChannelMapComparison> m_channels;
	mutable CIGRWLock m_channelsLock;
	std::vector<std::shared_ptr<CNetChannel>> m_releaseGameChannels;
	CIGCriticalSection m_releaseGameChannelsLock;
	std::vector<CigFixedSizeFunction<16, 0, void()>> m_channelsPendingDisconnect;
	CIGCriticalSection m_channelsPendingDisconnectLock;
	std::vector<std::shared_ptr<CNetChannel>> m_disconnectedChannels;
	CIGCriticalSection m_disconnectedChannelsLock;
	bool m_isServerMeshEnabled = false;
};
