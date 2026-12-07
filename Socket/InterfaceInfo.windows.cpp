#include "StdAfx.h"
#include "InterfaceInfo.h"
#include <iphlpapi.h>

SInterfaceInfo InterfaceInfo()
{
	CIG_FUNCTION_PROFILER(PROFILE_NETWORK);

	SInterfaceInfo result;
	ULONG sizePointer = 0;
	GetAdaptersAddresses(AF_UNSPEC, 0, nullptr, nullptr, &sizePointer);
	PIP_ADAPTER_ADDRESSES pAddresses = static_cast<PIP_ADAPTER_ADDRESSES>(CryModuleMalloc(sizePointer));
	if (GetAdaptersAddresses(AF_UNSPEC, 0, nullptr, pAddresses, &sizePointer) == ERROR_SUCCESS)
	{
		for (PIP_ADAPTER_ADDRESSES pAdapter = pAddresses; pAdapter != nullptr; pAdapter = pAdapter->Next)
		{
			if (pAdapter->OperStatus != IfOperStatusUp)
			{
				continue;
			}

			const IFTYPE ifType = pAdapter->IfType;
			for (PIP_ADAPTER_UNICAST_ADDRESS pUnicast = pAdapter->FirstUnicastAddress; pUnicast != nullptr; pUnicast = pUnicast->Next)
			{
				const sockaddr* pSockAddr = pUnicast->Address.lpSockaddr;
				if (pSockAddr == nullptr)
				{
					continue;
				}

				const ADDRESS_FAMILY family = pSockAddr->sa_family;
				if (family != AF_INET && family != AF_INET6)
				{
					continue;
				}

				CNetAddress address(pSockAddr);
				const uint8_t onLinkPrefixLength = pUnicast->OnLinkPrefixLength;
				const CryStringT<wchar_t> friendlyName(pAdapter->FriendlyName);

				if (ifType == IF_TYPE_SOFTWARE_LOOPBACK)
				{
					result.m_loopbackInterfaces[friendlyName].emplace_back(SInterfaceInfo::SInterfaceAddress{ std::move(address), onLinkPrefixLength });
					continue;
				}

				if (address.IsPrivate())
				{
					result.m_privateInterfaces[friendlyName].emplace_back(SInterfaceInfo::SInterfaceAddress{ std::move(address), onLinkPrefixLength });
				}
				else
				{
					result.m_publicInterfaces[friendlyName].emplace_back(SInterfaceInfo::SInterfaceAddress{ std::move(address), onLinkPrefixLength });
				}

				if (family == AF_INET6)
				{
					result.m_hasIpv6Support = true;
				}
			}
		}
	}

	CryModuleFree(pAddresses);
	return result;
}
