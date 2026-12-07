#pragma once

#include "NetAddress.h"
#include <CryString/CryString.h>
#include <EASTL/map.h>
#include <EASTL/vector.h>
#include <cstdint>

struct SInterfaceInfo
{
	struct SInterfaceAddress
	{
		CNetAddress m_address;
		uint8_t m_netMaskBits = 0;
	};

	using TInterfaceMap = eastl::map<CryStringT<wchar_t>, eastl::vector<SInterfaceAddress>>;

	TInterfaceMap m_loopbackInterfaces;
	TInterfaceMap m_privateInterfaces;
	TInterfaceMap m_publicInterfaces;
	bool m_hasIpv6Support = false;
};

SInterfaceInfo InterfaceInfo();
