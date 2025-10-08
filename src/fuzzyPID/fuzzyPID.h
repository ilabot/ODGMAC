#ifndef _FUZZY_PID_H_
#define _FUZZY_PID_H_

#ifdef __cplusplus
extern "C"
{
#endif

#include "math.h"
#include "stdlib.h"
#include "stdio.h"

    // Fuzzy quantity fields
    enum quantity_fields
    {
        qf_small = 5,
        qf_middle = 7,
        qf_large = 8
    };

#define qf_default qf_middle

    struct fuzzy
    {
        unsigned int input_num;
        unsigned int output_num;
        unsigned int fo_type;
        unsigned int *mf_type;
        int *mf_params;
        unsigned int df_type;
        int *rule_base;
        float *output;
    };

    struct PID
    {
        float kp;
        float ki;
        float kd;

        float delta_kp_max;
        float delta_ki_max;
        float delta_kd_max;

        float delta_kp;
        float delta_ki;
        float delta_kd;

        float error_max;
        float delta_error_max;

        float last_error;
        float current_error;

        float intergral;
        float intergral_up_limit;
        float intergral_low_limit;

        float dead_zone;
        float feed_forward;

        float output;

        int output_min_value;
        int output_middle_value;
        int output_max_value;

        float linear_adaptive_kp;

        struct fuzzy *fuzzy_struct;
    };

#define NB -3
#define NM -2
#define NS -1
#define ZO 0
#define PS 1
#define PM 2
#define PB 3

// #define pid_debug_print
// #define pid_dead_zone
// #define pid_integral_limit

// #define fuzzy_pid_debug_print
// #define fuzzy_pid_dead_zone
#define fuzzy_pid_integral_up_limit
#define fuzzy_pid_integral_low_limit
#define fuzzy_pid_rule_base_deep_copy

#define pid_params_count 8

#define max_error 12.0f
#define max_delta_error 12.0f

#define min_output 1
#define middle_output 60
#define max_output 120

    struct fuzzy *fuzzy_init(unsigned int input_num, unsigned int output_num);

    void fuzzy_params_init(struct fuzzy *fuzzy_struct, unsigned int mf_type, unsigned int fo_type, unsigned int df_type,
                           int mf_params[], int rule_base[][qf_default]);

    // float params[pid_params_count] = {kp, ki, kd, integral_up_limit, integral_low_limit, dead_zone, feed_forward, linear_adaptive_kp};
    struct PID *pid_init(float *params);

    struct PID *fuzzy_pid_init(float *params, float delta_k, struct fuzzy *fuzzy_struct);

    int pid_output(float real, float idea, struct PID *pid);

    int fuzzy_pid_output(float real, float idea, struct PID *pid);

    void delete_pid(struct PID *pid);

    void delete_fuzzy(struct fuzzy *fuzzy_struct);

#ifdef __cplusplus
}
#endif

#endif //_FUZZY_PID_H_
