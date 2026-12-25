---
layout: default
title: Laronidase
parent: Model Prediction Only (L5)
nav_order: 260
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-19
monitor_inn: "LARONIDASE"
predicted_indications: ["Sanfilippo syndrome"]
description: "Laronidase: predicted new indication Sanfilippo syndrome (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Laronidase
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Laronidase: Sanfilippo syndrome
{: .text-alpha }

## One-Sentence Summary

Laronidase is a recombinant human alpha-L-iduronidase enzyme replacement therapy used in mucopolysaccharidosis type I.
The TxGNN model predicts it may be relevant to **Sanfilippo syndrome**, but **no clinical trials** and **no publications that directly study Sanfilippo syndrome** are available, so this remains a model prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Sanfilippo syndrome |
| TxGNN Prediction Score | 0.9922 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for laronidase: "Mucopolysaccharide storage disorders are caused by the deficiency of specific lysosomal enzymes required for the catabolism of glycosaminoglycans (GAG). Mucopolysaccharidosis I (MPS I) is characterized by the deficiency of α-L-iduronidase, a lysosomal hydrolase which catalyzes the hydrolysis of terminal α-L-iduronic acid residues of dermatan sulfate and heparan sulfate. […] ALDURAZYME uptake by cells into lysosomes is most likely mediated by the mannose-6-phosphate-terminated oligosaccharide chains of laronidase binding to specific mannose-6-phosphate receptors." ([DailyMed: Aldurazyme (laronidase) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a80ac249-cae4-41f3-88bb-344088b20e60), label version 2026-09-11; accessed 2026-11-19.) Laronidase is a recombinant form of alpha-L-iduronidase, a lysosomal enzyme that breaks down glycosaminoglycans such as heparan sulfate and dermatan sulfate.

The link to Sanfilippo syndrome (MPS III) is weak. MPS III is caused by deficiencies in other heparan sulfate-degrading enzymes (SGSH, NAGLU, HGSNAT, GNS), so laronidase cannot replace the missing activity. The only shared element is heparan sulfate as a common substrate class, which is an indirect connection. MPS III is also mainly a disease of the central nervous system, and intravenous laronidase does not meaningfully cross the blood-brain barrier.

The high score (0.9922) most likely reflects closeness among related diseases in the MPS family rather than a true mechanistic fit. The prediction should be treated as a hypothesis, not as support for efficacy.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

None of the retrieved publications studies Sanfilippo syndrome directly. They concern MPS I or the mucopolysaccharidoses in general, and are listed only as background on laronidase.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [15126990](https://pubmed.ncbi.nlm.nih.gov/15126990/) | 2004 | RCT (Phase 3, MPS I) | The Journal of Pediatrics | Randomized, double-blind, placebo-controlled study confirming efficacy and safety of laronidase in MPS I; not MPS III |
| [40830667](https://pubmed.ncbi.nlm.nih.gov/40830667/) | 2025 | Phase 3 cross-over (MPS I) | Scientific Reports | Biosimilar laronidase compared with reference laronidase for urinary glycosaminoglycan levels in MPS I |
| [32340185](https://pubmed.ncbi.nlm.nih.gov/32340185/) | 2020 | Review | Int J Mol Sci | Efficacy and limitations of intravenous enzyme replacement across several MPS types |
| [31020996](https://pubmed.ncbi.nlm.nih.gov/31020996/) | 2019 | Systematic review | J Inherit Metab Dis | Limited real-world effectiveness data for enzyme replacement in MPS I |
| [15794739](https://pubmed.ncbi.nlm.nih.gov/15794739/) | 2005 | Clinical experience | Expert Opin Pharmacother | First 5 years of clinical experience with laronidase in MPS I |
| [33139350](https://pubmed.ncbi.nlm.nih.gov/33139350/) | 2021 | Cohort | Arch Dis Child | Time to treatment improved, but not time to diagnosis, in MPS I |
| [12196045](https://pubmed.ncbi.nlm.nih.gov/12196045/) | 2002 | Review | BioDrugs | Development overview of laronidase for MPS I |
| [23251908](https://pubmed.ncbi.nlm.nih.gov/23251908/) | 2012 | Preclinical (in vitro) | Acta Biochim Pol | Compared siRNA gene silencing with laronidase in cell cultures; laronidase showed no cytotoxicity; does not establish benefit in MPS III |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2398362 | Aldurazyme | Laronidase | Inj 100 U per ml, 5 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-laronidase-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for laronidase. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "The pharmacokinetics of laronidase were evaluated in 6-year-old or older patients (N=10 to 12) with MPS I who received 0.58 mg/kg of body weight once weekly of ALDURAZYME as a 4-hour infusion in the placebo-controlled clinical study (Study 1). After the 1 st, 12 th, and 26 th weekly infusions, the mean maximum plasma concentrations (C max ) ranged from 1.2 to 1.7 mcg/mL for the 3 time points. The mean area under the plasma concentration-time curve (AUC ∞ ) ranged from 4.5 to 6.9 mcg ∙ hour/mL. The mean volume of distribution (V z ) ranged from 0.24 to 0.60 L/kg." |

Source: [DailyMed: Aldurazyme (laronidase) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a80ac249-cae4-41f3-88bb-344088b20e60), label version 2026-09-11; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-laronidase-1 -->

<!-- review:begin nz-lsmpc-20261225-laronidase-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Aldurazyme, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Aldurazyme is indicated as long-term enzyme replacement therapy in patients with
> Mucopolysaccharidosis I (MPS I; α-L-iduronidase deficiency) to treat the non-neurological manifestations of the disease.

Source: [Aldurazyme — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/aldurazymeinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2398362; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-laronidase-1 -->

## Safety Considerations

**Drug Interactions** (2 minor interactions recorded):
- Chloroquine (Minor)
- Procaine (Minor)

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score. No trials or publications address Sanfilippo syndrome, and laronidase acts on a different enzyme pathway and does not reach the brain effectively, which is the main site of disease in this condition.

**To proceed, the following is needed:**
- Preclinical or clinical data directly testing laronidase in Sanfilippo syndrome
- Evidence on whether a central nervous system-targeted delivery approach could be feasible
- Mechanism of action data
- Warnings and contraindications from the New Zealand package insert

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The available literature is limited to reviews, an in vitro study and a single case report, and the only licence in New Zealand is cancelled" | No longer present after the report was regenerated (2026-11-12: the report was regenerated in 2026-11 and no longer contains this statement; was: Corrected) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Aldurazyme (laronidase) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a80ac249-cae4-41f3-88bb-344088b20e60) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Aldurazyme (laronidase) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a80ac249-cae4-41f3-88bb-344088b20e60) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Aldurazyme added as a quotation | Added a sourced section | [Aldurazyme — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/aldurazymeinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

