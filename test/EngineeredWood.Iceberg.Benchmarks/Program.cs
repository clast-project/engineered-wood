// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using BenchmarkDotNet.Running;

// BenchmarkDotNet finds this project from the current directory: run it from this project's directory.
BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
return 0;
