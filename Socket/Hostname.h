#pragma once

#include <CryString/CryString.h>

struct SHostname
{
	CryStringT<char> m_hostname;
	CryStringT<char> m_canonicalName;
};

SHostname Hostname();
