/*
    Copyright (C) 2026  Francesc Alted
    http://blosc.org
    License: MIT (see LICENSE.txt)

    Test for damaged chunks: the Blosc header asks for more bytes than the
    chunk holds, or the chunk is too small for a header.  Reading them must
    fail instead of using the memory behind the chunk.

    To compile this program:

    h5cc blosc_filter.c test_damaged_chunks.c -o test_damaged_chunks -lblosc -lpthread

    To run:

    $ ./test_damaged_chunks
    Blosc version info: 1.21.7.dev ($Date:: 2024-06-24 #$)
    Success!

*/

#include <stdio.h>
#include <stdlib.h>
#include "hdf5.h"
#include "blosc_filter.h"

#define SIZE 8000

int main(){

    /* Header of SIZE bytes stored without compression (flag 0x2), no data:
       version, versionlz, flags, typesize, nbytes, blocksize, cbytes */
    const unsigned char header[16] = {
        2, 1, 0x2, 1, 0x40, 0x1f, 0, 0, 0x40, 0x1f, 0, 0, 0x50, 0x1f, 0, 0};
    const size_t stored[] = {sizeof(header), 2};

    static unsigned char data_out[SIZE];
    const hsize_t shape[] = {SIZE};
    const hsize_t offset[] = {0};
    char *version, *date;
    char name[16];
    int r, i;
    int return_code = 1;

    hid_t fid = 0, sid = 0, dset = 0, plist = 0;

    /* Register the filter with the library */
    r = register_blosc(&version, &date);
    if(r<0) goto failed;
    printf("Blosc version info: %s (%s)\n", version, date);
    free(version);
    free(date);

    sid = H5Screate_simple(1, shape, NULL);
    if(sid<0) goto failed;

    fid = H5Fcreate("test_damaged_chunks.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    if(fid<0) goto failed;

    plist = H5Pcreate(H5P_DATASET_CREATE);
    if(plist<0) goto failed;

    /* Chunked layout required for filters */
    r = H5Pset_chunk(plist, 1, shape);
    if(r<0) goto failed;

    r = H5Pset_filter(plist, FILTER_BLOSC, H5Z_FLAG_OPTIONAL, 0, NULL);
    if(r<0) goto failed;

    for(i=0; i<2; i++){
        sprintf(name, "dset%d", i);
        dset = H5Dcreate(fid, name, H5T_NATIVE_UCHAR, sid, H5P_DEFAULT, plist, H5P_DEFAULT);
        if(dset<0) goto failed;

        r = H5Dwrite_chunk(dset, H5P_DEFAULT, 0, offset, stored[i], header);
        if(r<0) goto failed;

        /* This read must fail */
        H5E_BEGIN_TRY {
            r = H5Dread(dset, H5T_NATIVE_UCHAR, H5S_ALL, H5S_ALL, H5P_DEFAULT, data_out);
        } H5E_END_TRY;
        if(r>=0){
            fprintf(stderr, "Reading damaged chunk %d did not fail\n", i);
            goto failed;
        }

        H5Dclose(dset);
        dset = 0;
    }

    fprintf(stdout, "Success!\n");

    return_code = 0;

    failed:

    if(dset>0)  H5Dclose(dset);
    if(sid>0)   H5Sclose(sid);
    if(plist>0) H5Pclose(plist);
    if(fid>0)   H5Fclose(fid);

    return return_code;
}
