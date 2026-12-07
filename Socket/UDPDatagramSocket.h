#pragma once

#include "DatagramDispatcher.h"
#include "IRecvFromTarget.h"
#include "NetAddress.h"
#include <CryCore/StartupConfig/StartupConfig.h>
#include <CryString/CryString.h>
#include <CrySystem/TimeValue.h>
#include <CryThreading/CryThread.h>
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>

class CPacket;
class CUDPDatagramSocket;

using CUDPDatagramSocketPtr = std::shared_ptr<CUDPDatagramSocket>;

bool MakeSocketNonBlocking(SOCKET socket);

struct SSocketUDPConfig : public StartupConfig::IConfig
{
private:
	explicit SSocketUDPConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<SSocketUDPConfig>;

public:
	StartupConfig::SValue<int> send_buffer_min;
	StartupConfig::SValue<int> send_buffer_max;
	StartupConfig::SValue<float> send_buffer_growth_factor;
	StartupConfig::SValue<int> send_would_block_retries;
	StartupConfig::SValue<int> recv_buffer_min;
	StartupConfig::SValue<int> recv_buffer_max;
	StartupConfig::SValue<float> recv_buffer_growth_factor;
	StartupConfig::SValue<float> recv_buffer_max_fullness;
	StartupConfig::SValue<int> recv_burst_packets_max;
	StartupConfig::SValue<float> recv_burst_log_interval;
};

class alignas(128) CUDPDatagramSocket final : public CDatagramDispatcher, private IRecvFromTarget
{
public:
	static IDatagramSocketPtr FindOrCreate(const CNetAddress& addr, uint32_t flags);
	static IDatagramSocketPtr FindOrCreatePortScan(const CNetAddress& baseAddr, uint16_t maxPorts, int16_t portStep, uint32_t flags);

	~CUDPDatagramSocket() override;

	uint16_t GetBoundPort() const override;
	CNetAddress GetBoundAddress() const override;
	CryStackStringT<char, 512> GetBoundAddressString() const override;
	ESocketResult Send(const CPacket& packet, const CNetAddress& to) override;

private:
	friend class CInternetSimulatorSocket;

	enum : uint32_t
	{
		QUEUED_RECV = 1,
		WAIT_WRITABLE = 2,
		QUEUED_WRITABLE = 4,
	};

	class CManager
	{
	public:
		CUDPDatagramSocketPtr FindOrCreate(const CNetAddress& addr, uint32_t flags);
		void Unregister(CUDPDatagramSocket* pSocket);

	private:
		CIGCriticalSection m_lock;
		std::map<CNetAddress, CUDPDatagramSocket*> m_sockets;
	};

	CUDPDatagramSocket(const CNetAddress& addr, uint32_t flags);

	SOCKET GetSocket() const override;
	bool GetWaitWritable() const override;
	void ClearWaitWritable() override;
	void QueueRecvJob() override;

	bool ReInit(SOCKET oldSocket, uint32_t oldRegenCounter);
	void CloseSocket();
	bool ReportError(const char* functionThatErrored);
	int GetBufferSizeUncached(bool isSend) const;
	bool SetBufferSizeUncached(bool isSend, uint32_t requestedBufferSize);
	uint32_t GetBufferSize(bool isSend);
	bool SetBufferSize(bool isSend, uint32_t requestedBufferSize);
	void Recv();

	static CManager s_manager;

	const SSocketUDPConfig* m_config = nullptr;

	struct
	{
		CIGRWLock m_lock;
		SOCKET m_fd = INVALID_SOCKET;
		uint32_t m_regenCounter = 0;
		uint32_t m_recvBufferSize = 0;
		uint32_t m_sendBufferSize = 0;
		CNetAddress m_bindAddr;
		CryStringT<char> m_bindAddrString;
	} m_socket;

	uint32_t m_flags = 0;

	struct
	{
		CIGCriticalSection m_lock;
		std::unique_ptr<CPacket> m_pPacket;
	} m_recv;

	struct
	{
		CTimeValue m_lastBurstLogTime;
		std::atomic<uint32_t> m_numBursts{ 0 };
	} m_bursts;

	std::atomic<uint32_t> m_atomicFlags{ 0 };
};
