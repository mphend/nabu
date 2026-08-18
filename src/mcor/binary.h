//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <stdint.h>

namespace cor
{
uint16_t unpack16(const unsigned char *buffer);

uint32_t unpack32(const unsigned char *buffer);

uint64_t unpack64(const unsigned char *buffer);

double unpackDouble(const unsigned char *buffer);

// advances the pointer by the size
uint16_t unpack16(const unsigned char **buffer);

uint32_t unpack32(const unsigned char **buffer);

uint64_t unpack64(const unsigned char **buffer);

double unpackDouble(const unsigned char **buffer);

void pack16(unsigned char *buffer, uint16_t n);

void pack32(unsigned char *buffer, uint32_t n);

void pack64(unsigned char *buffer, uint64_t n);

void packDouble(unsigned char *buffer, double n);

// advances the pointer by the size
void pack16(unsigned char **buffer, uint16_t n);

void pack32(unsigned char **buffer, uint32_t n);

void pack64(unsigned char **buffer, uint64_t n);

void packDouble(unsigned char **buffer, double n);

}

