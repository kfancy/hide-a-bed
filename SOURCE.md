# Temporary Git package distribution

This branch distributes hide-a-bed-stub 2.3.0 from source commit
5aa66185972d8a59ffb0212d77a350c49f4c5806 in kfancy/hide-a-bed.
The canonical source package lives under stub/ on the source branches.

The contents were produced by running the stub tests, normal build and npm pack
on Node 24.22.2/npm 11.19.1. Both ESM and built CommonJS entry points are included.
Development dependencies and scripts are omitted here so installing this Git
distribution needs no build step. The runtime dependency declarations are unchanged.

ALF pins an exact distribution commit. Once the upstream npm release is available,
switch ALF back to the upstream hide-a-bed-stub registry package and retire this
temporary source. Do not edit application source on this distribution branch.
