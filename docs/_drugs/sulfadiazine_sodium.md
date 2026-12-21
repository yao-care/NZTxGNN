---
layout: default
title: Sulfadiazine Sodium
parent: Model Prediction Only (L5)
nav_order: 505
evidence_level: L5
indication_count: 2
drugbank_id: DB00359
monitor_inn: "Sulfadiazine"
predicted_indications: ["pneumocystosis", "punctate epithelial keratoconjunctivitis"]
last_modified_at: 2026-12-22
description: "Sulfadiazine Sodium: predicted new indication Pneumocystosis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Sulfadiazine Sodium
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Sulfadiazine Sodium: Pneumocystosis
{: .text-alpha }

## One-Sentence Summary

Sulfadiazine sodium is a sulfonamide antibacterial currently marketed in New Zealand as a 500 mg tablet.
The TxGNN model predicts it may be effective for **pneumocystosis**, supported by **0 registered clinical trials** and **19 publications**, none of which is a controlled study of sulfadiazine in this disease.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pneumocystosis |
| TxGNN Prediction Score | 0.9939 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for sulfadiazine sodium: "The systemic sulfonamides are bacteriostatic agents having a similar spectrum of activity. Sulfonamides competitively inhibit bacterial synthesis of folic acid (pteroylglutamic acid) from aminobenzoic acid. Resistant strains are capable of utilizing folic acid precursors or preformed folic acid." ([DailyMed: sulfadiazine prescribing information, Chartwell RX, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6032d6f7-cbce-4e5d-841c-a1e24b616f91), label version 2024-09-24; accessed 2026-12-21.) Sulfadiazine belongs to the sulfonamide class, which is generally known to block folic acid synthesis in microorganisms.

Pneumocystosis (Pneumocystis pneumonia) is an opportunistic lung infection, mainly in people with weakened immunity such as AIDS. Several of the supplied publications describe sulfonamides acting against Pneumocystis, and the standard drug of choice mentioned is trimethoprim-sulfamethoxazole, a related sulfonamide combination. An animal study in immunosuppressed rats reported that sulfonamides, including sulfadiazine, were very active against *Pneumocystis carinii* (PMID 3258144). This is preclinical and indirect support only, and it does not establish efficacy in patients.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

The list below prioritises the publications most relevant to the predicted disease. Study types were not yet classified in the data compiled for this report, so the type shown is inferred from the title and abstract.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [3258144](https://pubmed.ncbi.nlm.nih.gov/3258144/) | 1988 | Animal study | Antimicrob Agents Chemother | In immunosuppressed rats, sulfonamides (including sulfadiazine) and dapsone were very active against *Pneumocystis carinii*; adding a DHFR inhibitor did not clearly improve efficacy |
| [7355683](https://pubmed.ncbi.nlm.nih.gov/7355683/) | 1980 | Review | Am Fam Physician | Lists trimethoprim-sulfamethoxazole as drug of choice for pneumocystis pneumonia; sulfadiazine is mentioned only in a malaria combination |
| [2121456](https://pubmed.ncbi.nlm.nih.gov/2121456/) | 1990 | Review | Drugs | Summarises therapy and prophylaxis of systemic protozoan infections, including *P. carinii* and *Toxoplasma* |
| [2011633](https://pubmed.ncbi.nlm.nih.gov/2011633/) | 1991 | Review | Primary Care | Pneumocystis pneumonia is the most common opportunistic infection in AIDS |
| [7909657](https://pubmed.ncbi.nlm.nih.gov/7909657/) | 1994 | Review | Ann Intern Med | Management of AIDS-related opportunistic infections |
| [2996829](https://pubmed.ncbi.nlm.nih.gov/2996829/) | 1985 | Review | Clin Pharm | Treatment of infectious complications of AIDS, including Pneumocystis pneumonia |
| [21273373](https://pubmed.ncbi.nlm.nih.gov/21273373/) | 2011 | Retrospective study | J Med Microbiol | Epidemiology of 2,351 reported Pneumocystis pneumonia cases in mainland China over 50 years |
| [4537021](https://pubmed.ncbi.nlm.nih.gov/4537021/) | 1972 | Case series | Calif Med | 24 cases of Pneumocystis pneumonia in immunocompromised hosts; diagnosis and treatment problems |
| [7598298](https://pubmed.ncbi.nlm.nih.gov/7598298/) | 1995 | Clinical study | Ann Intern Med | Twice-weekly sulfadiazine-pyrimethamine to prevent toxoplasmic encephalitis relapse in AIDS (a different disease) |
| [8879855](https://pubmed.ncbi.nlm.nih.gov/8879855/) | 1996 | Clinical study | Clin Nephrol | Hypouricaemia in patients receiving high-dose trimethoprim-sulfamethoxazole (safety-related, not efficacy) |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2674912 | Sulfadiazin-Heyl | Sulfadiazine sodium | Tab 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

Related literature in the data compiled for this report notes that sulfonamides can cause kidney toxicity through crystal precipitation in the urinary tract (PMID 9562233), so renal function and hydration deserve attention.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high (0.9939), and animal data suggest sulfonamides act against Pneumocystis. However, no clinical trial or human study directly examines sulfadiazine for pneumocystosis, so the evidence level is L5. The usual treatment cited in the literature is trimethoprim-sulfamethoxazole, and safety label data are missing.

**To proceed, the following is needed:**
- Safety information from the Medsafe package insert (warnings and contraindications)
- Mechanism of action data
- Direct clinical evidence of sulfadiazine in pneumocystosis, and comparison with trimethoprim-sulfamethoxazole
- Check of drug interactions, which were not found in the data compiled for this report

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available for this drug" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: sulfadiazine prescribing information, Chartwell RX, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6032d6f7-cbce-4e5d-841c-a1e24b616f91) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

