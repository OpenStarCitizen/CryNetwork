#include "StdAfx.h"
#include "NetNub.h"
#include "Encryption/CryptoRNG.h"
#include "HalfSipHash.h"
#include "PacketTypeMetrics.h"
#include "../NetCVars.h"
#include "../Network.h"
#include "../Replication/ReplicationView.h"
#include "../Replication/ReplicationViewNetworked.h"
#include "../Socket/LocalDatagramSocket.h"
#include "../Socket/UDPDatagramSocket.h"
#include <algorithm>
#include <cstdarg>
#include <utility>

static StartupConfig::SAutoRegisterConfig<SNetNubConfig> g_AutoRegConfigSNetNubConfig;

static float ComputeAdmissionKeyRotationInterval(const SNetNubConfig* config)
{
	const CNetCVars& netCVars = CNetCVars::Get();
	const float minSafeInterval = std::max(
		netCVars.net_chan_inactivity_timeout * 0.5f,
		netCVars.net_chan_keepalive_timeout);
	const float configuredInterval = config->admission_key_rotation_interval.Get();
	const float clampedInterval = std::max(minSafeInterval, configuredInterval);

	if (clampedInterval > configuredInterval)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"Admission Key Rotation Interval Clamped",
			"admission_key_rotation_interval ($$ s) is below the minimum safe value ($$ s) and has been clamped",
			cig_trace::details::SField_float<cigTraceFldDef_Seconds>(configuredInterval),
			cig_trace::details::SField_float<cigTraceFldDef_Seconds>(clampedInterval));
	}

	return clampedInterval;
}

static CCryptoRNG g_admissionKeyGenerator;

class CDefaultNetDumpLogger : public INetDumpLogger
{
public:
	void Log(const char* format, ...) override
	{
		va_list args;
		va_start(args, format);
		if (gEnv != nullptr && gEnv->pSystem != nullptr && gEnv->pLog != nullptr)
		{
			gEnv->pLog->LogV(IMiniLog::eAlways, format, args);
		}
		va_end(args);
	}
};

static uint8_t GetBoundedInstanceId()
{
	const uint32_t instanceId = gEnv->pSystem->GetApplicationInstance(EProcCount_All);
	if (instanceId > 0xFFu)
	{
		CIG_TRACE_CRITICAL(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"Instance Id Overflow",
			"Application instance Id [$$] cannot be represented as uint8 - admission token key indices will be incorrect",
			static_cast<int32_t>(instanceId));
	}
	return static_cast<uint8_t>(instanceId);
}

CNetNub::CSocketGroup::~CSocketGroup()
{
	for (const std::shared_ptr<IDatagramSocket>& pSocket : m_sockets)
	{
		pSocket->UnregisterListener(*this);
	}
}

void CNetNub::CSocketGroup::AddSocket(std::shared_ptr<IDatagramSocket> pSocket)
{
	if (pSocket == nullptr)
	{
		return;
	}

	if (m_remoteHostType == EHostType::None)
	{
		CRY_ASSERT_MESSAGE(false, "Don't add sockets to groups without a valid remote host type");
		return;
	}

	if (std::find(m_sockets.begin(), m_sockets.end(), pSocket) == m_sockets.end())
	{
		m_sockets.push_back(pSocket);
		pSocket->RegisterListener(*this);
	}
}

void CNetNub::CSocketGroup::GetSocketUsage(
	std::map<uint16_t, uint32_t, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, uint32_t>>>& usage) const
{
	for (const std::shared_ptr<IDatagramSocket>& pSocket : m_sockets)
	{
		usage.emplace(pSocket->GetBoundPort(), static_cast<uint32_t>(pSocket.use_count() - 1));
	}
}

void CNetNub::CSocketGroup::OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket)
{
	m_nub->OnPacket(asyncRecvTime, *this, socket, from, std::move(pPacket));
}

void CNetNub::CSocketGroup::OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection)
{
	if (const std::shared_ptr<CNetChannel> pChannel = m_nub->GetChannelForSocketAndRemoteAddress(socket, from))
	{
		pChannel->Disconnect(std::move(disconnection));
	}
}

void CNetNub::CSocketGroup::OnWritable(IDatagramSocket& socket)
{
	const std::vector<std::shared_ptr<CNetChannel>, TempAllocator<std::shared_ptr<CNetChannel>>> channels = m_nub->GetChannelsForSocket(socket);
	for (const std::shared_ptr<CNetChannel>& pChannel : channels)
	{
		pChannel->OnWritable();
	}
}

CNetNub::CNetNub(CNetTimer& netTimer)
	: m_config(&gEnv->pStartupConfig->GetConfig<SNetNubConfig>())
	, m_netTimer(&netTimer)
	, m_trustedListeningSockets(this, gEnv->bIsService ? EHostType::GameServer : EHostType::None)
	, m_untrustedListeningSockets(
		this,
		(gEnv->bClient || gEnv->bIsService || (gEnv->bDedicated && !gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>().connect_to_hybrid.Get()))
			? EHostType::GameClient
			: EHostType::None)
	, m_connectingSockets(
		this,
		(gEnv->bClient || (gEnv->bDedicated && gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>().connect_to_hybrid.Get()))
			? EHostType::Replicant
			: EHostType::None)
	, m_localConnectingSockets(this, gEnv->bClient ? EHostType::Replicant : EHostType::None)
	, m_instanceId(GetBoundedInstanceId())
{
	if (!g_admissionKeyGenerator.GetRandomBytes(reinterpret_cast<uint8_t*>(&m_admissionKeyRing), sizeof(SAdmissionKeyRing)))
	{
		CIG_TRACE_ERROR(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"Admission Key Generation Failed",
			"Failed to generate admission key ring - admission tokens will not be secure");
	}

	const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
	QueueTimerCallback(asyncTime, &CNetNub::StatsTimerCallback);
	QueueTimerCallback(
		asyncTime + CTimeValue::FromSeconds(ComputeAdmissionKeyRotationInterval(m_config)),
		&CNetNub::AdmissionKeyRotationTimerCallback);
}

CNetNub::~CNetNub()
{
}

void CNetNub::GetNetworkInfo()
{
	CIG_PROFILE_FUNCTION();

	const SHostname host = Hostname();
	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Gateway },
		"Hostname",
		"Name: $$, Hostname: $$",
		cigTraceFld_text<cigTraceFldDef_Name>(host.m_hostname.c_str()),
		cigTraceFld_text<cigTraceFldDef_Hostname>(host.m_canonicalName.c_str()));

	const SInterfaceInfo interfaceInfo = InterfaceInfo();
	cigFld::ContentList interfaceList(10);

	for (const eastl::pair<const CryStringT<char>, eastl::vector<SInterfaceInfo::SInterfaceAddress>>& entry : interfaceInfo.m_loopbackInterfaces)
	{
		for (const SInterfaceInfo::SInterfaceAddress& addr : entry.second)
		{
			interfaceList.Add(
				"$$/$$ $$",
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(addr.m_addr.ToStringNoPort().c_str()),
				static_cast<uint32_t>(addr.m_prefixLength),
				"Loopback");
		}
	}

	for (const eastl::pair<const CryStringT<char>, eastl::vector<SInterfaceInfo::SInterfaceAddress>>& entry : interfaceInfo.m_privateInterfaces)
	{
		for (const SInterfaceInfo::SInterfaceAddress& addr : entry.second)
		{
			interfaceList.Add(
				"$$/$$ $$",
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(addr.m_addr.ToStringNoPort().c_str()),
				static_cast<uint32_t>(addr.m_prefixLength),
				"Private");
		}
	}

	for (const eastl::pair<const CryStringT<char>, eastl::vector<SInterfaceInfo::SInterfaceAddress>>& entry : interfaceInfo.m_publicInterfaces)
	{
		for (const SInterfaceInfo::SInterfaceAddress& addr : entry.second)
		{
			interfaceList.Add(
				"$$/$$ $$",
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(addr.m_addr.ToStringNoPort().c_str()),
				static_cast<uint32_t>(addr.m_prefixLength),
				"Public");
		}
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Gateway },
		"Network Interfaces",
		"IPv6 Supported: $$",
		interfaceInfo.m_hasIpv6Support,
		interfaceList);
}

void CNetNub::DetermineBindAddresses()
{
	CIG_PROFILE_FUNCTION();

	const SEngineConfigServerMesh& meshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();
	const char* const gameBindAddressStr = meshConfig.game_bind_address.Get();
	if (gameBindAddressStr != nullptr && gameBindAddressStr[0] != '\0')
	{
		STraceScope traceScope;
		bool resolved = false;
		const CigResult<SAddressInfo, EAddressInfoError> addrResult = AddressInfoFromName(eastl::basic_string_view<char>(gameBindAddressStr));
		if (addrResult)
		{
			for (const CNetAddress& addr : addrResult.GetSuccess().m_addresses)
			{
				if (addr.IsIPv4())
				{
					m_bindAddressGame = addr;
					resolved = true;
					break;
				}
			}
		}

		if (!resolved)
		{
			CIG_TRACE_ERROR(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Lobby },
				"Game Bind Address Resolution Failed",
				"Name resolution for '$$' failed - will bind to $$ instead",
				cigTraceFld_text<cigTraceFldDef_Address>(gameBindAddressStr),
				cigTraceFld_text<cigTraceFldDef_Address>(m_bindAddressGame.ToString().c_str()));
		}
	}

	const char* const serviceBindAddressStr = meshConfig.service_bind_address.Get();
	if (serviceBindAddressStr != nullptr && serviceBindAddressStr[0] != '\0')
	{
		STraceScope traceScope;
		bool resolved = false;
		const CigResult<SAddressInfo, EAddressInfoError> addrResult = AddressInfoFromName(eastl::basic_string_view<char>(serviceBindAddressStr));
		if (addrResult)
		{
			for (const CNetAddress& addr : addrResult.GetSuccess().m_addresses)
			{
				if (addr.IsIPv4())
				{
					m_bindAddressService = addr;
					resolved = true;
					break;
				}
			}
		}

		if (!resolved)
		{
			CIG_TRACE_ERROR(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Lobby },
				"Service Bind Address Resolution Failed",
				"Name resolution for '$$' failed - will bind to $$ instead",
				cigTraceFld_text<cigTraceFldDef_Address>(serviceBindAddressStr),
				cigTraceFld_text<cigTraceFldDef_Address>(m_bindAddressService.ToString().c_str()));
		}
	}
}

void CNetNub::CreateSocketGroups()
{
	CIG_PROFILE_FUNCTION();

	const SEngineConfigServerMesh& meshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();

	if (gEnv->bClient)
	{
		m_localConnectingSockets.AddSocket(CLocalDatagramSocket::FindOrCreate(0));
		m_untrustedListeningSockets.AddSocket(CLocalDatagramSocket::FindOrCreate(CNetwork::Get()->GetDefaultServerPort()));

		std::shared_ptr<IDatagramSocket> pGameSocket;
		const uint16_t gameBindPort = meshConfig.game_bind_port.Get();
		if (gameBindPort != 0)
		{
			CNetAddress bindAddr = m_bindAddressGame;
			bindAddr.ChangePort(gameBindPort);
			pGameSocket = CUDPDatagramSocket::FindOrCreate(bindAddr, 2);
		}
		if (pGameSocket == nullptr)
		{
			CNetAddress bindAddr = m_bindAddressGame;
			bindAddr.ChangePort(CNetwork::Get()->GetDefaultClientPort());
			pGameSocket = CUDPDatagramSocket::FindOrCreate(bindAddr, 2);
		}
		if (pGameSocket == nullptr)
		{
			CNetAddress bindAddr = m_bindAddressGame;
			bindAddr.ChangePort(0);
			pGameSocket = CUDPDatagramSocket::FindOrCreate(bindAddr, 2);
		}
		if (pGameSocket == nullptr)
		{
			CIG_TRACE_CRITICAL(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway, ETraceTag::Socket },
				"Socket Create Failed - Game Client",
				"Failed to create a game client socket");
		}
		m_boundPortGameClient = pGameSocket->GetBoundPort();
		m_connectingSockets.AddSocket(pGameSocket);
	}

	if (gEnv->bDedicated)
	{
		std::shared_ptr<IDatagramSocket> pGameServerSocket;
		const uint16_t gameBindPort = meshConfig.game_bind_port.Get();
		if (gameBindPort != 0)
		{
			CNetAddress bindAddr = m_bindAddressGame;
			bindAddr.ChangePort(gameBindPort);
			pGameServerSocket = CUDPDatagramSocket::FindOrCreate(bindAddr, 1);
		}
		else
		{
			CNetAddress bindAddr = m_bindAddressGame;
			bindAddr.ChangePort(CNetwork::Get()->GetDefaultServerPort());
			pGameServerSocket = CUDPDatagramSocket::FindOrCreatePortScan(bindAddr, 100, meshConfig.game_bind_sockets.Get(), 0);
		}

		if (pGameServerSocket == nullptr)
		{
			CIG_TRACE_CRITICAL(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway, ETraceTag::Socket },
				"Socket Create Failed - Game Server",
				"Failed to create a game server socket");
		}

		m_boundPortGameServer = pGameServerSocket->GetBoundPort();
		if (!meshConfig.connect_to_hybrid.Get() || gEnv->bIsService)
		{
			m_untrustedListeningSockets.AddSocket(pGameServerSocket);
			for (uint16_t i = 1; i < meshConfig.game_bind_sockets.Get(); ++i)
			{
				CNetAddress bindAddr = m_bindAddressGame;
				bindAddr.ChangePort(static_cast<uint16_t>(m_boundPortGameServer + i));
				m_untrustedListeningSockets.AddSocket(CUDPDatagramSocket::FindOrCreate(bindAddr, 0));
			}
		}
		else
		{
			m_connectingSockets.AddSocket(pGameServerSocket);
		}
	}

	if (gEnv->bIsService)
	{
		std::shared_ptr<IDatagramSocket> pServiceSocket;
		const uint16_t serviceBindPort = meshConfig.service_bind_port.Get();
		if (serviceBindPort != 0)
		{
			CNetAddress bindAddr = m_bindAddressService;
			bindAddr.ChangePort(serviceBindPort);
			pServiceSocket = CUDPDatagramSocket::FindOrCreate(bindAddr, 1);
		}
		else
		{
			CNetAddress bindAddr = m_bindAddressService;
			bindAddr.ChangePort(CNetwork::Get()->GetDefaultServicePort());
			pServiceSocket = CUDPDatagramSocket::FindOrCreatePortScan(bindAddr, 100, meshConfig.service_bind_sockets.Get(), 0);
		}

		if (pServiceSocket == nullptr)
		{
			CIG_TRACE_CRITICAL(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway, ETraceTag::Socket },
				"Socket Create Failed - Service",
				"Failed to create a service socket");
		}

		m_boundPortService = pServiceSocket->GetBoundPort();
		m_trustedListeningSockets.AddSocket(pServiceSocket);
		for (uint16_t i = 1; i < meshConfig.service_bind_sockets.Get(); ++i)
		{
			CNetAddress bindAddr = m_bindAddressService;
			bindAddr.ChangePort(static_cast<uint16_t>(m_boundPortService + i));
			m_trustedListeningSockets.AddSocket(CUDPDatagramSocket::FindOrCreate(bindAddr, 0));
		}
	}

	if (CShardSupervisorClient::s_pThis != nullptr)
	{
		CShardSupervisorClient::s_pThis->RegisterNetworkCallbacks(
			[this](const SIncomingConnectionParams& params)
			{
				ExpectIncomingConnection(params);
			},
			[this](const SOutgoingConnectionParams& params)
			{
				ConnectTo(params);
			});
	}
}

void CNetNub::Init()
{
	CIG_PROFILE_FUNCTION();
	GetNetworkInfo();
	DetermineBindAddresses();
	CreateSocketGroups();
}

void CNetNub::Shutdown()
{
	CIG_PROFILE_FUNCTION();
	if (CShardSupervisorClient::s_pThis != nullptr)
	{
		CShardSupervisorClient::s_pThis->RegisterNetworkCallbacks({}, {});
	}
}

uint16_t CNetNub::GetServerBindPort() const
{
	CRY_ASSERT_MESSAGE(gEnv->IsDedicated(), "This should only be called on servers");
	CRY_ASSERT_MESSAGE(!gEnv->IsDedicated() || m_boundPortGameServer, "Should not be called before network is initialized");
	return m_boundPortGameServer;
}

uint16_t CNetNub::GetServiceBindPort() const
{
	CRY_ASSERT_MESSAGE(gEnv->IsService(), "This should only be called on services");
	CRY_ASSERT_MESSAGE(!gEnv->IsService() || m_boundPortService, "Should not be called before network is initialized");
	return m_boundPortService;
}

void CNetNub::SetGameNubs(IGameNub_Deprecated* pGameServerNub, IGameNub_Deprecated* pGameClientNub)
{
	CRY_ASSERT(cigIsMainThread());
	CRY_ASSERT_MESSAGE((!pGameServerNub || pGameServerNub->IsServerNub()) && (!pGameClientNub || !pGameClientNub->IsServerNub()), "Game nub pointer arguments are the wrong type or the wrong way round");
	CryAutoWriteLock<CIGRWLock> lock(m_gameNubsLock, "void __cdecl CNetNub::SetGameNubs(struct IGameNub_Deprecated *,struct IGameNub_Deprecated *)", true, "m_gameNubsLock");
	m_pGameServerNub = pGameServerNub;
	m_pGameClientNub = pGameClientNub;
}

void CNetNub::DeleteNub(SDisconnectionInfo&& disconnection)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(cigIsMainThread());

	if (CNetMessenger* pMessenger = CNetwork::Get()->GetMessenger())
	{
		pMessenger->EnableRegistration();
	}

	if (gEnv->bClient)
	{
		CNetwork::Get()->SetLocalClientPlayerId(0);
	}

	{
		CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "void __cdecl CNetNub::DeleteNub(struct SDisconnectionInfo &&)", true, "m_channelsLock");
		for (const std::pair<const SAddressPairKey, std::shared_ptr<CNetChannel>>& entry : m_channels)
		{
			SDisconnectionInfo disconnectionCopy(disconnection);
			entry.second->Disconnect(std::move(disconnectionCopy));
		}
	}

	{
		CryAutoWriteLock<CIGRWLock> lock(m_gameNubsLock, "void __cdecl CNetNub::DeleteNub(struct SDisconnectionInfo &&)", true, "m_gameNubsLock");
		m_pGameServerNub = nullptr;
		m_pGameClientNub = nullptr;
	}
}

bool CNetNub::ConnectTo(const SOutgoingConnectionParams& connectionParams)
{
	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway, ETraceTag::Connection },
		"Nub ConnectTo",
		"Connection requested to: $$",
		connectionParams.m_address.c_str());

	if (connectionParams.m_address.empty())
	{
		return false;
	}

	CNetAddress resolvedAddress;
	const CigResult<SAddressInfo, EAddressInfoError> addrResult = AddressInfoFromName(eastl::basic_string_view<char>(connectionParams.m_address.c_str(), connectionParams.m_address.length()));
	if (addrResult)
	{
		const eastl::vector<CNetAddress>& addresses = addrResult.GetSuccess().m_addresses;
		if (!addresses.empty())
		{
			resolvedAddress = addresses[0];
		}
	}
	else
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Gateway, ETraceTag::Connection },
			"Connect To Address Resolution Failed",
			"Name resolution for '$$' failed",
			cigTraceFld_text<cigTraceFldDef_Address>(connectionParams.m_address.c_str()));
	}

	CSocketGroup& socketGroup = resolvedAddress.IsLocal() ? m_localConnectingSockets : m_connectingSockets;
	std::shared_ptr<IDatagramSocket> pSocket;
	if (!socketGroup.m_sockets.empty())
	{
		if (socketGroup.m_roundRobinCounter >= socketGroup.m_sockets.size())
		{
			socketGroup.m_roundRobinCounter = 0;
		}
		pSocket = socketGroup.m_sockets[socketGroup.m_roundRobinCounter++];
	}

	SConnectionParams params;
	params.m_info = connectionParams.m_info;
	params.m_additionalInfo = connectionParams.m_additionalInfo;
	const std::shared_ptr<CNetChannel> pChannel = CreateChannel(resolvedAddress, params, std::move(pSocket), socketGroup.m_remoteHostType, false);
	return pChannel != nullptr;
}

void CNetNub::GetProfilingStatistics(SNetworkProfilingStats& stats)
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(cigIsMainThread());

	stats.m_channelStats.clear();

	CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "void __cdecl CNetNub::GetProfilingStatistics(struct SNetworkProfilingStats &)", true, "m_channelsLock");
	const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
	stats.m_channelStats.reserve(m_channels.size());

	for (const std::pair<const SAddressPairKey, std::shared_ptr<CNetChannel>>& entry : m_channels)
	{
		SNetChannelStats& channelStats = stats.m_channelStats.emplace_back();
		entry.second->GetChannelStatistics(asyncTime, channelStats);
		stats.m_bandwidthStats.m_totalBitsPerSecondSent += channelStats.m_bitsPerSecondSent;
		stats.m_bandwidthStats.m_totalBitsPerSecondRecv += channelStats.m_bitsPerSecondRecv;
	}

	stats.m_generalChannelStats.m_numChannelsConnecting = m_statistics.m_numClientsConnecting;
	stats.m_generalChannelStats.m_numChannelsInGame = m_statistics.m_numClientsInGame;
}

int CNetNub::GetNumChannels() const
{
	CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "int __cdecl CNetNub::GetNumChannels(void) const", true, "m_channelsLock");
	return static_cast<int>(m_channels.size());
}

void CNetNub::StatsTimerCallback(CTimeValue asyncExpiryTime)
{
	CIG_PROFILE_FUNCTION();

	float bitsPerSecondUp = 0.0f;
	float bitsPerSecondDown = 0.0f;
	uint32_t numClientsConnected = 0;
	uint32_t numClientsInGame = 0;

	{
		CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "void __cdecl CNetNub::StatsTimerCallback(class CTimeValue)", true, "m_channelsLock");
		numClientsConnected = static_cast<uint32_t>(m_channels.size());
		for (const std::pair<const SAddressPairKey, std::shared_ptr<CNetChannel>>& entry : m_channels)
		{
			const CNetChannel::SStatistics channelStats = entry.second->GetStatistics();
			bitsPerSecondUp += channelStats.m_bitsPerSecondUp;
			bitsPerSecondDown += channelStats.m_bitsPerSecondDown;
			if (entry.second->GetContextViewState() == eCVS_InGame)
			{
				++numClientsInGame;
			}
		}
	}

	uint32_t numClientsConnecting = 0;
	{
		CryAutoLock<CIGCriticalSection> lock(m_incomingConnectionLock, "void __cdecl CNetNub::StatsTimerCallback(class CTimeValue)");
		numClientsConnecting = static_cast<uint32_t>(m_incomingConnectionMap.size());
	}

	{
		CryAutoWriteLock<CIGRWLock> lock(m_statisticsLock, "void __cdecl CNetNub::StatsTimerCallback(class CTimeValue)", true, "m_statisticsLock");
		m_statistics.m_bitsPerSecondUp = bitsPerSecondUp;
		m_statistics.m_bitsPerSecondDown = bitsPerSecondDown;
		m_statistics.m_numClientsConnecting = numClientsConnecting;
		m_statistics.m_numClientsConnected = numClientsConnected;
		m_statistics.m_numClientsInGame = numClientsInGame;
	}

	QueueTimerCallback(gEnv->pTimer->GetAsyncTime() + CTimeValue::FromSeconds(0.25f), &CNetNub::StatsTimerCallback);
}

void CNetNub::AdmissionKeyRotationTimerCallback(CTimeValue asyncExpiryTime)
{
	TAdmissionKey newKey = 0;
	if (g_admissionKeyGenerator.GetRandomBytes(reinterpret_cast<uint8_t*>(&newKey), sizeof(TAdmissionKey)))
	{
		const uint32_t nextIndex = m_admissionKeyIndex ^ 1u;
		m_admissionKeyRing.m_keys[nextIndex] = newKey;
		_InterlockedExchange(reinterpret_cast<volatile long*>(&m_admissionKeyIndex), static_cast<long>(nextIndex));
	}
	else
	{
		CIG_TRACE_ERROR(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"Admission Key Rotation Failed",
			"Failed to generate new admission key during rotation - key will not be rotated");
	}

	QueueTimerCallback(
		asyncExpiryTime + CTimeValue::FromSeconds(ComputeAdmissionKeyRotationInterval(m_config)),
		&CNetNub::AdmissionKeyRotationTimerCallback);
}

INetNub_Deprecated::SStatistics CNetNub::GetStatistics() const
{
	CryAutoReadLock<CIGRWLock> lock(m_statisticsLock, "struct INetNub_Deprecated::SStatistics __cdecl CNetNub::GetStatistics(void) const", true, "m_statisticsLock");
	return m_statistics;
}

bool CNetNub::GetIsServerMeshEnabled() const
{
	return m_isServerMeshEnabled;
}

void CNetNub::OnStartNetworkFrame()
{
	CIG_PROFILE_FUNCTION();
	CRY_ASSERT(cigIsMainThread());

	CryAutoLock<CIGCriticalSection> lock(m_releaseGameChannelsLock, "void __cdecl CNetNub::ProcessReleasedGameChannels(void)");
	for (const std::shared_ptr<CNetChannel>& pChannel : m_releaseGameChannels)
	{
		pChannel->ReleaseGameChannel();
	}
	m_releaseGameChannels.clear();
}

void CNetNub::ExpectIncomingConnection(const SIncomingConnectionParams& params)
{
	{
		CryAutoLock<CIGCriticalSection> lock(m_incomingConnectionLock, "void __cdecl CNetNub::ExpectIncomingConnection(const struct SIncomingConnectionParams &)");
		if (!m_incomingConnectionMap.emplace(params.m_info.m_sessionGuid, params).second)
		{
			return;
		}
	}

	const float waitTimeout = CNetCVars::Get().net_max_wait_for_incoming_connection;
	if (gEnv->bDedicated && waitTimeout > 0.0f)
	{
		const CryStringT<char> sessionGuid = params.m_info.m_sessionGuid;
		m_netTimer->AddTimer(
			gEnv->pTimer->GetAsyncTime() + CTimeValue::FromSeconds(waitTimeout),
			[this, sessionGuid](CTimeValue asyncExpiryTime)
			{
				CigFunction<void()> failureCallback;
				{
					CryAutoLock<CIGCriticalSection> lock(m_incomingConnectionLock, "auto __cdecl CNetNub::ExpectIncomingConnection::<lambda_1>::operator ()(class CTimeValue) const");
					const std::map<CryStringT<char>, SIncomingConnectionParams, stl::less_stricmp<CryStringT<char>>>::iterator it = m_incomingConnectionMap.find(sessionGuid);
					if (it == m_incomingConnectionMap.end())
					{
						return;
					}
					failureCallback = std::move(it->second.m_failureCallback);
					m_incomingConnectionMap.erase(it);
				}

				if (failureCallback)
				{
					failureCallback();
				}
			});
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
		"Expect Incoming Connection",
		"session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$",
		cigTraceFld_text<cigTraceFldDef_SessionId>(params.m_info.m_sessionGuid.c_str()),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(params.m_info.m_remoteNodeId.m_val),
		cigTraceFld_text<cigTraceFldDef_Nickname>(params.m_info.m_nickname.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(params.m_info.m_playerGEID));
}

void CNetNub::OnPacket(CTimeValue asyncRecvTime, CSocketGroup& socketGroup, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket)
{
	CPacket* const pRawPacket = pPacket.get();
	if (pRawPacket == nullptr || !pRawPacket->ValidateHeader())
	{
		return;
	}

	if (!gEnv->bClient && m_config->nub_token_validation_enabled.Get())
	{
		const SAdmissionTokenCache admissionToken = pRawPacket->GetAdmissionToken();
		const uint16_t boundPort = htons(socket.GetBoundPort());
		bool tokenValid = false;

		if (pRawPacket->GetFrameType() == EPacketType::ConnectRequest)
		{
			tokenValid = (admissionToken.m_keyIndex == 0xDC) && (ntohl(admissionToken.m_token) == 0xC5E73E61u);
		}
		else
		{
			if (admissionToken.m_keyIndex != m_instanceId)
			{
				return;
			}

			const uint64_t input = (static_cast<uint64_t>(boundPort) << 32)
				^ AdmissionAddrXor(from)
				^ (static_cast<uint64_t>(admissionToken.m_keyIndex) << 48);
			const TAdmissionToken expectedToken = ntohl(admissionToken.m_token);
			for (const TAdmissionKey key : m_admissionKeyRing.m_keys)
			{
				if (HalfSipHash24(key, input) == expectedToken)
				{
					tokenValid = true;
					break;
				}
			}
		}

		if (!tokenValid)
		{
			return;
		}
	}

	if (!pRawPacket->IsEncrypted())
	{
		if (!pRawPacket->VerifyAndStripChecksum())
		{
			return;
		}
	}

	if (const std::shared_ptr<CNetChannel> pExistingChannel = GetChannelForSocketAndRemoteAddress(socket, from))
	{
		pExistingChannel->ProcessPacket(asyncRecvTime, std::move(pPacket));
		return;
	}

	if (pRawPacket->GetFrameType() == EPacketType::ConnectRequest)
	{
		CryStringT<char> sessionGuid;
		SNetworkNodeId nodeId = INVALID_NETWORK_NODE_ID;
		CryStringT<char> serviceId;
		if (CNetChannel::ProcessConnectRequestHeader(this, nullptr, from, *pRawPacket, sessionGuid, nodeId, serviceId))
		{
			std::shared_ptr<CNetChannel> pNewChannel;
			{
				CryAutoLock<CIGCriticalSection> lock(m_incomingConnectionLock, "void __cdecl CNetNub::OnPacket(class CTimeValue,class CNetNub::CSocketGroup &,struct IDatagramSocket &,const class CNetAddress &,class std::unique_ptr<class CPacket,struct std::default_delete<class CPacket> > &&)");
				const std::map<CryStringT<char>, SIncomingConnectionParams, stl::less_stricmp<CryStringT<char>>>::iterator it = m_incomingConnectionMap.find(sessionGuid);
				if (it == m_incomingConnectionMap.end())
				{
					return;
				}

				if (it->second.m_info.m_remoteNodeId == INVALID_NETWORK_NODE_ID)
				{
					it->second.m_info.m_remoteNodeId = nodeId;
				}
				it->second.m_info.m_serviceId = serviceId;

				SConnectionParams connParams;
				connParams.m_info = it->second.m_info;
				connParams.m_additionalInfo = it->second.m_additionalInfo;
				pNewChannel = CreateChannel(from, connParams, socket.shared_from_this(), socketGroup.m_remoteHostType, true);
				m_incomingConnectionMap.erase(it);
			}

			if (pNewChannel != nullptr)
			{
				pNewChannel->ProcessPacket(asyncRecvTime, std::move(pPacket));
			}
		}
	}
}

void CNetNub::NetDumpConnection()
{
	CIG_PROFILE_FUNCTION();

	CDefaultNetDumpLogger logger;
	logger.Log("Local nub:");

	CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "void __cdecl CNetNub::NetDumpConnection(void)", true, "m_channelsLock");
	for (const std::pair<const SAddressPairKey, std::shared_ptr<CNetChannel>>& entry : m_channels)
	{
		entry.second->NetDumpConnection(logger);
	}
}

std::shared_ptr<CNetChannel> CNetNub::GetChannelForSocketAndRemoteAddress(const IDatagramSocket& socket, const CNetAddress& remoteIp) const
{
	const SAddressPairKey key{ socket.GetBoundAddress(), remoteIp };
	CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "class std::shared_ptr<class CNetChannel> __cdecl CNetNub::GetChannelForSocketAndRemoteAddress(const struct IDatagramSocket &,const class CNetAddress &) const", true, "m_channelsLock");
	const std::map<SAddressPairKey, std::shared_ptr<CNetChannel>, SChannelMapComparison>::const_iterator it = m_channels.find(key);
	if (it == m_channels.end())
	{
		return nullptr;
	}

	const std::shared_ptr<CNetChannel>& pChannel = it->second;
	CRY_ASSERT(pChannel && (pChannel->GetRemoteIp() == key.m_remote) && (pChannel->GetLocalIp() == key.m_local));
	return pChannel;
}

std::vector<std::shared_ptr<CNetChannel>, TempAllocator<std::shared_ptr<CNetChannel>>> CNetNub::GetChannelsForSocket(const IDatagramSocket& socket) const
{
	const SLocalAddressRangeKey compareLocal{ socket.GetBoundAddress() };
	std::vector<std::shared_ptr<CNetChannel>, TempAllocator<std::shared_ptr<CNetChannel>>> result;

	CryAutoReadLock<CIGRWLock> lock(m_channelsLock, "class std::vector<class std::shared_ptr<class CNetChannel>,struct TempAllocator<class std::shared_ptr<class CNetChannel> > > __cdecl CNetNub::GetChannelsForSocket(const struct IDatagramSocket &) const", true, "m_channelsLock");
	using TChannelConstIterator = std::map<SAddressPairKey, std::shared_ptr<CNetChannel>, SChannelMapComparison>::const_iterator;
	const std::pair<TChannelConstIterator, TChannelConstIterator> range = m_channels.equal_range(compareLocal);
	result.reserve(static_cast<size_t>(std::distance(range.first, range.second)));
	for (TChannelConstIterator it = range.first; it != range.second; ++it)
	{
		const std::shared_ptr<CNetChannel>& pChannel = it->second;
		CRY_ASSERT(pChannel && (pChannel->GetLocalIp() == compareLocal.m_local));
		result.push_back(pChannel);
	}

	return result;
}

std::shared_ptr<CNetChannel> CNetNub::CreateChannel(
	const CNetAddress& remoteIp,
	const SConnectionParams& params,
	std::shared_ptr<IDatagramSocket> pSocket,
	EHostType remoteHostType,
	bool bIsIncomingConnection)
{
	CIG_PROFILE_FUNCTION();

	if (remoteIp.IsNull())
	{
		CRY_ASSERT_MESSAGE(false, "Unresolved address");
		return nullptr;
	}

	const std::shared_ptr<CNetChannel> pChannel = std::make_shared<CNetChannel>(remoteIp, params, remoteHostType, this, std::move(pSocket));

	{
		CryAutoWriteLock<CIGRWLock> lock(m_channelsLock, "class std::shared_ptr<class CNetChannel> __cdecl CNetNub::CreateChannel(const class CNetAddress &,const struct SConnectionParams &,class std::shared_ptr<struct IDatagramSocket>,enum EHostType,bool)", true, "m_channelsLock");
		const SAddressPairKey key{ pChannel->GetLocalIp(), remoteIp };
		const std::map<SAddressPairKey, std::shared_ptr<CNetChannel>, SChannelMapComparison>::iterator it = m_channels.find(key);
		if (it == m_channels.end())
		{
			m_channels.emplace(key, pChannel);
		}
		else
		{
			const std::shared_ptr<CNetChannel>& pExisting = it->second;
			if (pExisting != nullptr && !pExisting->IsSuicidal())
			{
				if ((remoteHostType == EHostType::GameClient
						&& (pExisting->m_params.m_info.m_accountId == pChannel->m_params.m_info.m_accountId
							|| pExisting->m_params.m_info.m_playerGEID == pChannel->m_params.m_info.m_playerGEID))
					|| pExisting->m_params.m_info.m_remoteNodeId == pChannel->m_params.m_info.m_remoteNodeId
					|| pExisting->m_connectionId.m_indexAndSalt == pChannel->m_connectionId.m_indexAndSalt)
				{
					CRY_ASSERT_MESSAGE(false, "Tried to create duplicate channel");
				}
				return nullptr;
			}
			it->second = pChannel;
		}
	}

	if (!bIsIncomingConnection)
	{
		pChannel->ConnectTimerCallback(pChannel->m_initTime);
	}
	if (!pChannel->IsLocal())
	{
		pChannel->QueueTimerCallback(CNetChannel::ETimerCallbackFlag::Inactivity, pChannel->m_initTime, &CNetChannel::InactivityTimerCallback);
	}

	{
		CryAutoReadLock<CIGRWLock> lock(m_gameNubsLock, "class std::shared_ptr<class CNetChannel> __cdecl CNetNub::CreateChannel(const class CNetAddress &,const struct SConnectionParams &,class std::shared_ptr<struct IDatagramSocket>,enum EHostType,bool)", true, "m_gameNubsLock");
		IGameNub_Deprecated* const pGameNub = (gEnv->bDedicated || bIsIncomingConnection) ? m_pGameServerNub : m_pGameClientNub;
		if (pGameNub != nullptr)
		{
			pChannel->SetGameChannel(pGameNub->CreateChannel(pChannel.get()).get());
		}
	}

	if (gEnv->bClient)
	{
		CNetwork::Get()->SetLocalClientPlayerId(params.m_info.m_playerGEID);
	}

	return pChannel;
}

void CNetNub::ProcessChannelsPendingDisconnect()
{
	std::vector<CigFixedSizeFunction<16, 0, void()>, TempAllocator<CigFixedSizeFunction<16, 0, void()>>> pendingCallbacks;
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelsPendingDisconnectLock, "void __cdecl CNetNub::ProcessChannelsPendingDisconnect(void)");
		pendingCallbacks.reserve(m_channelsPendingDisconnect.size());
		for (CigFixedSizeFunction<16, 0, void()>& cb : m_channelsPendingDisconnect)
		{
			pendingCallbacks.push_back(std::move(cb));
		}
		m_channelsPendingDisconnect.clear();
	}

	for (const CigFixedSizeFunction<16, 0, void()>& cb : pendingCallbacks)
	{
		cb();
	}
}

void CNetNub::ProcessDisconnectedChannels()
{
	CIG_PROFILE_FUNCTION();

	CryAutoWriteLock<CIGRWLock> channelsLock(m_channelsLock, "void __cdecl CNetNub::ProcessDisconnectedChannels(void)", true, "m_channelsLock");
	CryAutoLock<CIGCriticalSection> disconnectedLock(m_disconnectedChannelsLock, "void __cdecl CNetNub::ProcessDisconnectedChannels(void)");

	for (const std::shared_ptr<CNetChannel>& pChannel : m_disconnectedChannels)
	{
		CRY_ASSERT(pChannel->IsDead());
		const SAddressPairKey key{ pChannel->GetLocalIp(), pChannel->GetRemoteIp() };
		const std::map<SAddressPairKey, std::shared_ptr<CNetChannel>, SChannelMapComparison>::iterator it = m_channels.find(key);
		if (it != m_channels.end() && it->second == pChannel)
		{
			m_channels.erase(it);
		}
	}
	m_disconnectedChannels.clear();
}

void CNetNub::NetworkTick()
{
	CIG_PROFILE_FUNCTION();
	ProcessChannelsPendingDisconnect();
	ProcessDisconnectedChannels();
}

void CNetNub::SendDisconnectInfoImmediate_UNSAFE(const SDisconnectionInfo& disconnection) const
{
	if (disconnection.m_cause == eDC_ConnectionReset)
	{
		return;
	}

	CPacket packet(EPacketType::Disconnect);
	CNetChannel::WriteDisconnectPacket(disconnection, packet);

	for (const std::pair<const SAddressPairKey, std::shared_ptr<CNetChannel>>& entry : m_channels)
	{
		CNetChannel* const pChannel = entry.second.get();
		if (pChannel->IsLocal() || pChannel->IsDead())
		{
			continue;
		}
		pChannel->Send(packet);
	}
}

void CNetNub::GetTrustedPortUsage(
	std::map<uint16_t, uint32_t, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, uint32_t>>>& usage) const
{
	m_trustedListeningSockets.GetSocketUsage(usage);
}

void CNetNub::GetUntrustedPortUsage(
	std::map<uint16_t, uint32_t, std::less<uint16_t>, TempAllocator<std::pair<const uint16_t, uint32_t>>>& usage) const
{
	m_untrustedListeningSockets.GetSocketUsage(usage);
}
