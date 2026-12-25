---
layout: default
title: Nevirapine
parent: Model Prediction Only (L5)
nav_order: 319
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "NEVIRAPINE"
predicted_indications: ["feline acquired immunodeficiency syndrome", "simian immunodeficiency virus infection", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter"]
description: "Nevirapine: predicted new indication Feline acquired immunodeficiency syndrome (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Nevirapine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Nevirapine: Feline acquired immunodeficiency syndrome
{: .text-alpha }

## One-Sentence Summary

Nevirapine is a non-nucleoside reverse transcriptase inhibitor, originally used to treat HIV infection and AIDS.
The TxGNN model predicts it may be effective for **feline acquired immunodeficiency syndrome**, but there are **no clinical trials** and only **1 publication** (a preclinical biochemical and structural study), so the evidence is weak.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Feline acquired immunodeficiency syndrome |
| TxGNN Prediction Score | 0.9985 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Nevirapine is an NNRTI that binds an allosteric pocket of HIV-1 reverse transcriptase (RT). This description relies on its known drug class. According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for nevirapine: "Nevirapine is an antiretroviral drug. […] Nevirapine is a non-nucleoside reverse transcriptase inhibitor (NNRTI) of HIV-1. Nevirapine binds directly to reverse transcriptase (RT) and blocks the RNA-dependent and DNA-dependent DNA polymerase activities by causing a disruption of the enzyme's catalytic site." ([DailyMed: nevirapine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f6c3eed-2a5d-46ed-9a7c-59715f338a15), label version 2026-10-08; accessed 2026-11-19.)

Feline immunodeficiency virus (FIV) is a lentivirus, like HIV, and it also depends on a reverse transcriptase. This gives a plausible mechanistic rationale. However, NNRTIs are generally weak or inactive against FIV RT because the NNRTI binding pocket differs. The high TxGNN score therefore probably reflects the shared lentiviral disease class and not demonstrated activity.

The only publication retrieved (2023) compares NNRTIs, including nevirapine, efavirenz and rilpivirine, against feline and human immunodeficiency virus RT. It is preclinical, and the available text does not show the direction of the result. FIV infection in cats is a veterinary condition, not a human clinical indication, so this prediction is a research consideration and not a human repurposing opportunity.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [38031646](https://pubmed.ncbi.nlm.nih.gov/38031646/) | 2023 | Biochemical/structural in vitro study | Journal of Veterinary Science | Compares nevirapine, efavirenz and rilpivirine against feline and human immunodeficiency virus RT to assess NNRTI potential for FIV; the direction of the result cannot be confirmed from the available text |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2014947 | Viramune Suspension | Nevirapine | Oral suspension 10 mg per ml | Yes |
| 2640023 | Nevirapine Viatris | Nevirapine | Tab 200 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-nevirapine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for nevirapine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Nevirapine is highly lipophilic and is essentially nonionized at physiologic pH. Following intravenous administration to healthy adults, the apparent volume of distribution (Vdss) of nevirapine was 1.21 ± 0.09 L/kg, suggesting that nevirapine is widely distributed in humans." |

Source: [DailyMed: nevirapine prescribing information, Macleods Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2620b114-f53f-44f1-8708-697e86343090), label version 2024-08-14; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-nevirapine-1 -->

<!-- review:begin nz-lsmpc-20261225-nevirapine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Nevirapine Viatris, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Nevirapine Viatris is indicated for use in combination with other antiretroviral agents for the treatment of HIV-1 infection in adults.
> Resistant virus emerges rapidly and uniformly when nevirapine is administered as monotherapy.

Source: [Nevirapine Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/NevirapineAlphapharmtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2640023; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-nevirapine-1 -->

## Safety Considerations

- **Conditions listed as contraindications or high-risk in the knowledge graph** (these are graph associations, not package insert text): liver failure, liver disease, drug-induced liver injury, gallbladder disease, chronic hepatitis B and C virus infection, hepatitis C virus infection, exanthem, Stevens-Johnson syndrome, toxic epidermal necrolysis, Lyell syndrome, rhabdomyolysis, nodular fasciitis.
- **Drug Interactions**: 100 interactions were recorded. The first 20 reviewed are all of Moderate severity, including rabeprazole, bupropion, aprepitant, clarithromycin, the corticosteroids (dexamethasone, betamethasone, budesonide, prednisolone, triamcinolone), saxagliptin, linagliptin, eliglustat, naltrexone, naloxegol, naldemedine, cisapride, granisetron, ondansetron, nitisinone and orlistat. Nevirapine is known to induce CYP3A4 and CYP2B6, which likely underlies many of these.

Please refer to the package insert for the full warnings and contraindications, as label-based data were not available.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a high model score and a single preclinical paper. NNRTIs are generally weak against FIV RT, and FIV infection is not a human indication. It carries notable liver and skin toxicity risks.

<!-- review:begin nz-lic-20261106-nevirapine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Nevirapine is also no longer actively marketed in New Zealand (both licences cancelled), and it carries notable liver and skin toxicity risks." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nevirapine-1 -->

**To proceed, the following is needed:**
- Full text of PMID 38031646 to confirm whether nevirapine showed activity against FIV RT
- Mechanism of action data and the Medsafe package insert warnings and contraindications
- Veterinary efficacy and safety studies, if a veterinary application is to be considered
- A decision on whether this non-human indication is in scope for this evaluation

---

*Other predictions with lower priority:* **Simian immunodeficiency virus infection** (L4, Hold) is a model-system finding. Native SIV RT is generally resistant to NNRTIs, and NNRTI activity appears only in engineered SHIV chimeras carrying HIV-1 RT. **Neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter** (L5, Hold) has no mechanistic link, trials or literature, and the safety burden would be significant in a paediatric neurological population.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Nevirapine is also no longer actively marketed in New Zealand (both licences cancelled), and i" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data are not available in the data compiled for this report, so this description relies on its known drug class" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-11-20; earlier version kept in the record) | [DailyMed: nevirapine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f6c3eed-2a5d-46ed-9a7c-59715f338a15) |
| 2026-12-24 | Pharmacokinetics section added (Distribution), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: nevirapine prescribing information, Macleods Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2620b114-f53f-44f1-8708-697e86343090) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Nevirapine Viatris added as a quotation | Added a sourced section | [Nevirapine Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/NevirapineAlphapharmtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

